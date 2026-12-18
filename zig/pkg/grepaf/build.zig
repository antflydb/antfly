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

pub fn releaseVersion(b: *std.Build) []const u8 {
    return b.option([]const u8, "grep-version", "Standalone grep release version") orelse "0.1.0-dev";
}

pub fn add(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize) void {
    const strip = b.option(bool, "strip", "Omit debug information from grep builds") orelse false;
    addConfigured(b, target, optimize, releaseVersion(b), strip);
    if (strip) @import("../../build_support/embedded/shared_library.zig").stripBuildGraph(b);
}

pub fn addConfigured(b: *std.Build, target: std.Build.ResolvedTarget, optimize: std.lang.Optimize, release_version: []const u8, strip: bool) void {
    const fst = b.createModule(.{ .root_source_file = b.path("lib/fst/src/mod.zig"), .target = target, .optimize = optimize });
    const regex = b.createModule(.{ .root_source_file = b.path("lib/regex/src/mod.zig"), .target = target, .optimize = optimize });
    regex.addImport("antfly_fst", fst);
    const grapheme = b.createModule(.{ .root_source_file = b.path("lib/tokenizer/src/grapheme.zig"), .target = target, .optimize = optimize });
    regex.addImport("antfly_grapheme", grapheme);
    const json = b.createModule(.{ .root_source_file = b.path("lib/json/src/mod.zig"), .target = target, .optimize = optimize });
    const http = b.createModule(.{ .root_source_file = b.path("lib/httpx/src/httpx.zig"), .target = target, .optimize = optimize });
    http.addImport("antfly-json", json);
    const lib = b.addModule("grepaf", .{ .root_source_file = b.path("pkg/grepaf/src/root.zig"), .target = target, .optimize = optimize });
    lib.addImport("antfly_encoding", b.createModule(.{ .root_source_file = b.path("lib/encoding/src/mod.zig"), .target = target, .optimize = optimize }));
    const hash = b.createModule(.{ .root_source_file = b.path("lib/hash/src/mod.zig"), .target = target, .optimize = optimize, .link_libc = true });
    const compress = b.createModule(.{ .root_source_file = b.path("lib/compress/src/mod.zig"), .target = target, .optimize = optimize });
    compress.addImport("antfly_hash", hash);
    lib.addImport("antfly_predicate_client", b.createModule(.{ .root_source_file = b.path("lib/decisions/predicate_client.zig"), .target = target, .optimize = optimize }));
    const image = @import("../../lib/image/build_support.zig").createModule(b, b.path("lib/image"), target, optimize, hash);
    const decision_evidence = b.createModule(.{ .root_source_file = b.path("lib/decisions/evidence.zig"), .target = target, .optimize = optimize });
    const source_evidence = b.createModule(.{ .root_source_file = b.path("lib/source_evidence/root.zig"), .target = target, .optimize = optimize });
    source_evidence.addImport("antfly_decision_evidence", decision_evidence);
    source_evidence.addImport("antfly_image", image);
    lib.addImport("antfly_source_evidence", source_evidence);
    lib.addImport("antfly_decision_evidence", decision_evidence);
    lib.addImport("antfly_hash", hash);
    lib.addImport("antfly_compress", compress);
    const syntax = b.createModule(.{ .root_source_file = b.path("lib/syntax/src/root.zig"), .target = target, .optimize = optimize });
    syntax.addImport("util", b.createModule(.{ .root_source_file = b.path("lib/syntax/src/vendor/yuku/util/root.zig"), .target = target, .optimize = optimize }));
    syntax.addImport("dialect", b.addOptions().createModule());
    const syntax_codegen = b.addOptions();
    syntax_codegen.addOption(bool, "source_maps", false);
    syntax.addImport("codegen_options", syntax_codegen.createModule());
    // Cache ABI includes every parser/grammar byte, projection code and Zig's
    // compiler version. Source caches cannot outlive a parser implementation.
    var parser_hash = std.crypto.hash.sha2.Sha256.init(.{});
    parser_hash.update(@import("builtin").zig_version_string);
    const cache_io = b.graph.io;
    var parser_dir = b.root.openDir(cache_io, "lib/syntax/src", .{ .iterate = true }) catch @panic("open native parser sources");
    defer parser_dir.close(cache_io);
    var walker = parser_dir.walk(b.allocator) catch @panic("walk native parser sources");
    defer walker.deinit();
    b.dependOnDirectoryContents(b.path("lib/syntax/src"));
    var parser_paths: std.ArrayList([]const u8) = .empty;
    while (walker.next(cache_io) catch @panic("read parser paths")) |entry| if (entry.kind == .file) {
        b.dependOnFileContents(b.path(b.fmt("lib/syntax/src/{s}", .{entry.path})));
        parser_paths.append(b.allocator, b.allocator.dupe(u8, entry.path) catch @panic("parser path allocation")) catch @panic("parser path allocation");
    } else if (entry.kind == .directory) {
        b.dependOnDirectoryContents(b.path(b.fmt("lib/syntax/src/{s}", .{entry.path})));
    };
    std.mem.sort([]const u8, parser_paths.items, {}, struct {
        fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.order(u8, lhs, rhs) == .lt;
        }
    }.less);
    for (parser_paths.items) |path| {
        const bytes = parser_dir.readFileAlloc(cache_io, path, b.allocator, .limited(64 * 1024 * 1024)) catch @panic("read parser source");
        parser_hash.update(path);
        parser_hash.update(&.{0});
        parser_hash.update(bytes);
        b.allocator.free(bytes);
    }
    parser_hash.update(@embedFile("src/source.zig"));
    var parser_digest: [32]u8 = undefined;
    parser_hash.final(&parser_digest);
    // Verified image facts must retire when any validator/codec source changes.
    var image_hash = std.crypto.hash.sha2.Sha256.init(.{});
    image_hash.update(@import("builtin").zig_version_string);
    b.dependOnDirectoryContents(b.path("lib/image/src"));
    image_hash.update(@embedFile("../../lib/source_evidence/root.zig"));
    image_hash.update(@embedFile("../../lib/decisions/evidence.zig"));
    image_hash.update(@embedFile("src/image_descriptor.zig"));
    var image_dir = b.root.openDir(cache_io, "lib/image/src", .{ .iterate = true }) catch @panic("open image sources");
    defer image_dir.close(cache_io);
    var image_walk = image_dir.walk(b.allocator) catch @panic("walk image sources");
    defer image_walk.deinit();
    var image_paths: std.ArrayList([]const u8) = .empty;
    while (image_walk.next(cache_io) catch @panic("image source paths")) |entry| if (entry.kind == .file) {
        b.dependOnFileContents(b.path(b.fmt("lib/image/src/{s}", .{entry.path})));
        image_paths.append(b.allocator, b.allocator.dupe(u8, entry.path) catch @panic("image path allocation")) catch @panic("image path allocation");
    } else if (entry.kind == .directory) b.dependOnDirectoryContents(b.path(b.fmt("lib/image/src/{s}", .{entry.path})));
    std.mem.sort([]const u8, image_paths.items, {}, struct {
        fn less(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.order(u8, lhs, rhs) == .lt;
        }
    }.less);
    for (image_paths.items) |path| {
        const bytes = image_dir.readFileAlloc(cache_io, path, b.allocator, .limited(16 * 1024 * 1024)) catch @panic("read image source");
        image_hash.update(path);
        image_hash.update(&.{0});
        image_hash.update(bytes);
        b.allocator.free(bytes);
    }
    var image_digest: [32]u8 = undefined;
    image_hash.final(&image_digest);
    const cache_options = b.addOptions();
    cache_options.addOption([32]u8, "image_validator_digest", image_digest);
    cache_options.addOption([32]u8, "parser_digest", parser_digest);
    cache_options.addOption(bool, "workspace_profile", b.option(bool, "grep-workspace-profile", "Emit bounded per-request workspace phase timings to stderr (diagnostic build)") orelse false);
    lib.addImport("grep_cache_options", cache_options.createModule());
    lib.addImport("antfly_syntax", syntax);
    lib.addImport("antfly_regex", regex);
    lib.addImport("httpx", http);
    const profile_mod = b.createModule(.{ .root_source_file = b.path("pkg/grepaf/bench/regex_profile.zig"), .target = target, .optimize = optimize, .link_libc = true });
    profile_mod.addImport("antfly_regex", regex);
    const profile = b.addExecutable(.{ .name = "grepaf-regex-profile", .root_module = profile_mod });
    b.step("grep-profile", "Build in-process VM/JIT profiling utility").dependOn(&b.addInstallArtifact(profile, .{}).step);
    const main = b.createModule(.{ .root_source_file = b.path("pkg/grepaf/src/main.zig"), .target = target, .optimize = optimize });
    main.addImport("grepaf", lib);
    const version = b.addOptions();
    version.addOption([]const u8, "version", release_version);
    const build_options = version.createModule();
    main.addImport("grep_build_options", build_options);
    lib.addImport("grep_build_options", build_options);
    main.strip = strip;
    main.link_libc = true;
    lib.link_libc = true;
    const exe = b.addExecutable(.{ .name = "grepaf", .root_module = main });
    const install = b.addInstallArtifact(exe, .{});
    b.step("grepaf", "Build the native regex and decision-search CLI").dependOn(&install.step);
    b.getInstallStep().dependOn(&install.step);
    const run = b.addRunArtifact(exe);
    run.addPassthruArgs();
    b.step("grep-run", "Run grepaf").dependOn(&run.step);
    const bench = b.addSystemCommand(&.{"python3"});
    bench.addFileArg(b.path("pkg/grepaf/bench/compare.py"));
    bench.addArtifactArg(exe);
    bench.addPassthruArgs();
    b.step("grep-bench", "Benchmark grep throughput and peak RSS against optional ripgrep").dependOn(&bench.step);
    const unit_filter = b.option([]const u8, "grep-test-filter", "Run grep unit tests matching this substring");
    const tests = b.addTest(.{ .name = "grepaf-unit-test", .root_module = lib, .filters = if (unit_filter) |filter| &.{filter} else &.{} });
    const unit_build = b.step("grep-unit-build", "Build portable package unit tests without executing them");
    unit_build.dependOn(&b.addInstallArtifact(tests, .{}).step);
    const test_run = b.addRunArtifact(tests);
    const test_step = b.step("grep-test", "Run native grep unit and integration tests");
    const unit_step = b.step("grep-unit", "Run native grep, regex, grammar and dictionary unit tests");
    test_step.dependOn(unit_step);
    unit_step.dependOn(&test_run.step);
    for ([_]*std.Build.Module{ decision_evidence, source_evidence }, [_][]const u8{ "grepaf-decision-evidence-test", "grepaf-source-evidence-test" }) |module, name| {
        const evidence_tests = b.addTest(.{ .name = name, .root_module = module });
        unit_step.dependOn(&b.addRunArtifact(evidence_tests).step);
        unit_build.dependOn(&b.addInstallArtifact(evidence_tests, .{}).step);
    }
    // Imported cascade, vote and revision contracts run in lib-decisions-test.
    const predicate_tests = b.addTest(.{ .root_module = lib.import_table.get("antfly_predicate_client").?, .filters = &.{"predicate_client.test."} });
    unit_step.dependOn(&b.addRunArtifact(predicate_tests).step);
    const search_mod = b.createModule(.{ .root_source_file = b.path("lib/regex/src/search.zig"), .target = target, .optimize = optimize, .link_libc = true });
    search_mod.addImport("antfly_grapheme", grapheme);
    const regex_search_tests = b.addTest(.{ .root_module = search_mod });
    unit_step.dependOn(&b.addRunArtifact(regex_search_tests).step);
    const grammar_tests = b.addTest(.{ .root_module = b.createModule(.{ .root_source_file = b.path("lib/syntax/src/grammar.zig"), .target = target, .optimize = optimize }) });
    unit_step.dependOn(&b.addRunArtifact(grammar_tests).step);
    const dictionary_tests = b.addTest(.{ .root_module = b.createModule(.{ .root_source_file = b.path("lib/compress/src/brotli/shared_dictionary.zig"), .target = target, .optimize = optimize }) });
    unit_step.dependOn(&b.addRunArtifact(dictionary_tests).step);
    const harden_mod = b.createModule(.{ .root_source_file = b.path("pkg/grepaf/tests/harden.zig"), .target = target, .optimize = .safe, .link_libc = true });
    const harden_regex = b.createModule(.{ .root_source_file = b.path("lib/regex/src/mod.zig"), .target = target, .optimize = .safe, .link_libc = true });
    harden_regex.addImport("antfly_fst", b.createModule(.{ .root_source_file = b.path("lib/fst/src/mod.zig"), .target = target, .optimize = .safe }));
    harden_regex.addImport("antfly_grapheme", b.createModule(.{ .root_source_file = b.path("lib/tokenizer/src/grapheme.zig"), .target = target, .optimize = .safe }));
    const harden_syntax = b.createModule(.{ .root_source_file = b.path("lib/syntax/src/root.zig"), .target = target, .optimize = .safe });
    harden_syntax.addImport("util", b.createModule(.{ .root_source_file = b.path("lib/syntax/src/vendor/yuku/util/root.zig"), .target = target, .optimize = .safe }));
    harden_syntax.addImport("dialect", b.addOptions().createModule());
    harden_syntax.addImport("codegen_options", syntax_codegen.createModule());
    const harden_compress = b.createModule(.{ .root_source_file = b.path("lib/compress/src/mod.zig"), .target = target, .optimize = .safe });
    harden_compress.addImport("antfly_hash", b.createModule(.{ .root_source_file = b.path("lib/hash/src/mod.zig"), .target = target, .optimize = .safe, .link_libc = true }));
    harden_mod.addImport("antfly_regex", harden_regex);
    harden_mod.addImport("antfly_syntax", harden_syntax);
    harden_mod.addImport("antfly_compress", harden_compress);
    const fuzz_target = b.option(enum { regex, parsers, dictionaries, codecs }, "grep-fuzz-target", "Select one coverage-guided hardening target");
    const fuzz_filters: []const []const u8 = if (fuzz_target) |value| switch (value) {
        .regex => &.{"coverage fuzz regex"},
        .parsers => &.{"coverage fuzz pinned"},
        .dictionaries => &.{"coverage fuzz dictionaries"},
        .codecs => &.{"coverage fuzz bzip2"},
    } else &.{};
    const harden = b.addTest(.{ .name = "grepaf-harden-test", .root_module = harden_mod, .filters = fuzz_filters });
    b.step("grep-harden-build", "Build portable hardening test executable without running it").dependOn(&b.addInstallArtifact(harden, .{}).step);
    const harden_run = b.addRunArtifact(harden);
    const harden_step = b.step("grep-harden", "Run bounded malformed-input mutation and coverage fuzz seeds");
    harden_step.dependOn(&harden_run.step);
    test_step.dependOn(harden_step);
    // Black-box fixtures exercise Debug safety and ownership, not successful
    // allocation stack unwinding. Keep the shipped CLI's allocator unchanged.
    const cli_test_mod = b.createModule(.{ .root_source_file = b.path("pkg/grepaf/src/cli_test_root.zig"), .target = target, .optimize = optimize, .link_libc = true });
    cli_test_mod.addImport("grepaf", lib);
    cli_test_mod.addImport("grep_build_options", build_options);
    const cli_tests = b.addExecutable(.{ .name = "grepaf-cli-test", .root_module = cli_test_mod });
    b.step("grep-cli-test-build", "Build the ownership-checking CLI integration driver").dependOn(&b.addInstallArtifact(cli_tests, .{}).step);
    const integration = b.addSystemCommand(&.{"python3"});
    integration.addFileArg(b.path("pkg/grepaf/tests/test_cli.py"));
    integration.addArtifactArg(cli_tests);
    const fixture_mod = b.createModule(.{ .root_source_file = b.path("pkg/grepaf/tests/local_inference_fixture.zig"), .target = target, .optimize = optimize, .link_libc = true });
    const fixture = b.addLibrary(.{ .name = "grepaf-inference-fixture", .linkage = .dynamic, .root_module = fixture_mod });
    b.step("grep-fixture-build", "Build the portable local inference fixture without executing it").dependOn(&b.addInstallArtifact(fixture, .{}).step);
    integration.addArtifactArg(fixture);
    test_step.dependOn(&integration.step);
    const native_streams = b.addSystemCommand(&.{"python3"});
    native_streams.addFileArg(b.path("pkg/grepaf/tests/test_native_streams.py"));
    native_streams.addArtifactArg(cli_tests);
    b.step("grep-native-streams", "Test native textual artifact stream contracts").dependOn(&native_streams.step);
    test_step.dependOn(&native_streams.step);
    const federation = b.addSystemCommand(&.{"python3"});
    federation.addFileArg(b.path("pkg/grepaf/tests/test_federation.py"));
    federation.addArtifactArg(cli_tests);
    test_step.dependOn(&federation.step);
    const cloud_integration = b.addSystemCommand(&.{"python3"});
    cloud_integration.addFileArg(b.path("pkg/grepaf/tests/test_cloud.py"));
    cloud_integration.addArtifactArg(cli_tests);
    test_step.dependOn(&cloud_integration.step);
    const codex_hook = b.addSystemCommand(&.{"python3"});
    codex_hook.addFileArg(b.path("pkg/grepaf/tests/test_codex_hook.py"));
    codex_hook.addArtifactArg(cli_tests);
    test_step.dependOn(&codex_hook.step);
    const catalog_integration = b.addSystemCommand(&.{"python3"});
    catalog_integration.addFileArg(b.path("pkg/grepaf/tests/test_catalog.py"));
    catalog_integration.addArtifactArg(cli_tests);
    test_step.dependOn(&catalog_integration.step);
    const differential_tools = b.addSystemCommand(&.{"python3"});
    differential_tools.addFileArg(b.path("pkg/grepaf/tests/test_differential_tools.py"));
    test_step.dependOn(&differential_tools.step);
    const benchmark_tools = b.addSystemCommand(&.{"python3"});
    benchmark_tools.addFileArg(b.path("pkg/grepaf/tests/test_benchmark_tools.py"));
    test_step.dependOn(&benchmark_tools.step);
    const retained_tools = b.addSystemCommand(&.{"python3"});
    retained_tools.addFileArg(b.path("pkg/grepaf/tests/test_retained_tools.py"));
    test_step.dependOn(&retained_tools.step);
    const compatibility = b.addSystemCommand(&.{"python3"});
    compatibility.addFileArg(b.path("pkg/grepaf/tests/check_compatibility.py"));
    compatibility.addArg("--check");
    test_step.dependOn(&compatibility.step);
    const evaluation = b.addSystemCommand(&.{"python3"});
    evaluation.addFileArg(b.path("pkg/grepaf/bench/evaluate.py"));
    evaluation.addArtifactArg(exe);
    evaluation.addArgs(&.{ "--fixture", "--min-recall", "1", "--min-precision", "1" });
    b.step("grep-eval", "Evaluate labeled coding searches using local protocol fixtures").dependOn(&evaluation.step);
}
