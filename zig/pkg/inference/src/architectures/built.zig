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

//! Architecture families compiled into this build. Every build includes all of
//! them except two development-only narrowings: antfly-inference-dev built
//! with `-Ddev-architectures=a,b` (measuring one architecture without
//! compiling the rest) and test binaries built with `-Dtest-architectures=a,b`
//! (iterating on one architecture's tests). The two options are independent:
//! test compilations read only `test_architectures`, everything else only
//! `dev_architectures`. Gates and CI never set either (see build.zig).
//!
//! An excluded family's `ArchConfig` payload is `noreturn`, so code that only
//! runs for that family is never analyzed; the few places that construct one
//! return `error.ArchitectureNotBuilt` instead. A test that belongs to one
//! family starts with `try built.skipUnless(.family);`, which keeps its body
//! out of an excluded family's test binary.

const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("build_options");

pub const Family = enum {
    bert,
    modern_bert,
    nomic_bert,
    embedding_gemma2,
    deberta,
    t5,
    gpt,
    whisper,
    florence,
    clip,
    clap,
    gliner,
    layoutlmv3,
    inkling2,
    qwen4,
    diffusion_gemma,
    parakeet,
};

const dev_selection: []const u8 = if (@hasDecl(build_options, "dev_architectures")) build_options.dev_architectures else "all";
const test_selection: []const u8 = if (@hasDecl(build_options, "test_architectures")) build_options.test_architectures else "all";
const selection = if (builtin.is_test) test_selection else dev_selection;
const option_name = if (builtin.is_test) "-Dtest-architectures" else "-Ddev-architectures";

/// True when every family is compiled in (the only state outside development
/// builds).
pub const all = std.mem.eql(u8, selection, "all");

/// The selection as given on the command line ("all" in full builds), for
/// test runners and diagnostics.
pub const description: []const u8 = selection;

pub fn has(comptime family: Family) bool {
    if (all) return true;
    return comptime selected[@backingInt(family)];
}

const selected = blk: {
    var result: [@typeInfo(Family).@"enum".field_names.len]bool = @splat(false);
    if (!all) {
        @setEvalBranchQuota(20_000);
        var names = std.mem.tokenizeScalar(u8, selection, ',');
        if (names.peek() == null) @compileError(option_name ++ " is empty; name at least one architecture family or omit it");
        while (names.next()) |name| {
            const family = std.meta.stringToEnum(Family, name) orelse
                @compileError(option_name ++ ": unknown architecture family '" ++ name ++ "'");
            result[@backingInt(family)] = true;
        }
    }
    break :blk result;
};

pub fn hasAny(comptime families: []const Family) bool {
    inline for (families) |family| if (has(family)) return true;
    return false;
}

/// Skips a test that belongs to `family` when this build excludes it. The
/// check is comptime, so the rest of the test body is never analyzed:
/// `try built.skipUnless(.qwen4);` as the test's first statement.
pub inline fn skipUnless(comptime family: Family) error{SkipZigTest}!void {
    if (comptime !has(family)) return error.SkipZigTest;
}

/// `skipUnless` for a test that needs any one of `families`.
pub inline fn skipUnlessAny(comptime families: []const Family) error{SkipZigTest}!void {
    if (comptime !hasAny(families)) return error.SkipZigTest;
}

/// Skips a shared test that builds an `ArchConfig` payload (`.gpt`,
/// `.gliner_boundary`, ...) when this build makes that payload `noreturn`.
pub inline fn skipUnlessPayload(comptime tag: @import("model_definition.zig").ArchType) error{SkipZigTest}!void {
    if (comptime !@import("model_definition.zig").hasPayload(tag)) return error.SkipZigTest;
}

/// Skips a shared test that needs an `ArchSession` or any `ArchConfig` value:
/// a build of only non-`ArchConfig` families (inkling2, qwen4, ...) has none.
pub inline fn skipUnlessAnyPayload() error{SkipZigTest}!void {
    if (comptime !@import("model_definition.zig").hasAnyPayload()) return error.SkipZigTest;
}

/// `T` when any of `families` is built, otherwise `noreturn`.
pub fn Payload(comptime families: []const Family, comptime T: type) type {
    return if (hasAny(families)) T else noreturn;
}

/// The error for a model whose family this build excludes. Callers gate at
/// comptime so the excluded family's code is never analyzed:
/// `if (comptime !built.has(.qwen4)) return built.notBuilt(.qwen4);`
pub fn notBuilt(comptime family: Family) error{ArchitectureNotBuilt} {
    std.log.err("architecture '{s}' is not built into this binary; rebuild with " ++ option_name ++ " including it", .{@tagName(family)});
    return error.ArchitectureNotBuilt;
}

/// Marks a pruned test binary. The inference test runner refuses to run a
/// binary containing this test when ANTFLY_GATE is set, so a gate can never
/// pass on a `-Dtest-architectures` build, including one built elsewhere.
pub const pruned_test_marker = "-Dtest-architectures pruned build";

test {
    if (comptime builtin.is_test and !all) _ = PrunedTestMarker;
}

const PrunedTestMarker = struct {
    test "-Dtest-architectures pruned build" {
        std.log.info("test binary built with -Dtest-architectures={s}", .{selection});
    }
};
