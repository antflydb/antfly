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
//! them except antfly-inference-dev configured with `-Ddev-architectures=a,b`,
//! a development-only option for measuring one architecture without compiling
//! the rest. Test compilations always include every family.
//!
//! An excluded family's `ArchConfig` payload is `noreturn`, so code that only
//! runs for that family is never analyzed; the few places that construct one
//! return `error.ArchitectureNotBuilt` instead.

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

const selection: []const u8 = if (@hasDecl(build_options, "dev_architectures")) build_options.dev_architectures else "all";

/// True when every family is compiled in (the only state outside dev builds).
pub const all = builtin.is_test or std.mem.eql(u8, selection, "all");

pub fn has(comptime family: Family) bool {
    if (all) return true;
    return comptime selected[@backingInt(family)];
}

const selected = blk: {
    var result: [@typeInfo(Family).@"enum".field_names.len]bool = @splat(false);
    if (!all) {
        @setEvalBranchQuota(20_000);
        var names = std.mem.tokenizeScalar(u8, selection, ',');
        if (names.peek() == null) @compileError("-Ddev-architectures is empty; name at least one architecture family or omit it");
        while (names.next()) |name| {
            const family = std.meta.stringToEnum(Family, name) orelse
                @compileError("-Ddev-architectures: unknown architecture family '" ++ name ++ "'");
            result[@backingInt(family)] = true;
        }
    }
    break :blk result;
};

pub fn hasAny(comptime families: []const Family) bool {
    inline for (families) |family| if (has(family)) return true;
    return false;
}

/// `T` when any of `families` is built, otherwise `noreturn`.
pub fn Payload(comptime families: []const Family, comptime T: type) type {
    return if (hasAny(families)) T else noreturn;
}

/// The error for a model whose family this build excludes. Callers gate at
/// comptime so the excluded family's code is never analyzed:
/// `if (comptime !built.has(.qwen4)) return built.notBuilt(.qwen4);`
pub fn notBuilt(comptime family: Family) error{ArchitectureNotBuilt} {
    std.log.err("architecture '{s}' is not built into this binary; rebuild with -Ddev-architectures including it", .{@tagName(family)});
    return error.ArchitectureNotBuilt;
}
