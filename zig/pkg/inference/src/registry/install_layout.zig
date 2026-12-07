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

//! On-disk layout of managed model installations.
//!
//! ```
//! <models>/
//!   .antfly-blobs/sha256/<aa>/<digest>      content store (blob_store.zig)
//!   <owner>/<name>/                          one container per Hub repository
//!     default/                               the variant-less (auto) selection
//!     gguf:Q4_K_M/                           one installation per selection
//!     onnx@release%2Fv2/                     percent-encoded where needed
//!     .<install>.antfly-download.lock        per-installation pull state
//! ```
//!
//! Every installation is still one self-contained directory with its own
//! receipt, publication, lease and runtime identity; only its location
//! changed. The receipt is authoritative for identity: the directory name is a
//! deterministic, human-readable encoding of the requested variant, chosen so
//! that every variant maps to a distinct, filesystem-safe name.
//!
//! Earlier releases installed `auto` at `<owner>/<name>` and explicit variants
//! at `<owner>/<name>--antfly-<sha256(variant)[0..16]>`. Those legacy paths are
//! still resolved, and `model_store.migrateLegacy` moves them into the
//! container on the next pull.

const std = @import("std");
const builtin = @import("builtin");
const managed_receipt = @import("managed_receipt.zig");

pub const default_install_name = "default";
/// Longest encoded install name before falling back to a digest suffix.
const max_install_name_len = 160;
const legacy_variant_marker = "--antfly-";

fn isPlainByte(c: u8, first: bool) bool {
    return switch (c) {
        'A'...'Z', 'a'...'z', '0'...'9', '_', '-', '+', '=', ',', '@' => true,
        // A leading dot would hide the installation from discovery.
        '.' => !first,
        // Windows reserves ':' in path components.
        ':' => builtin.os.tag != .windows,
        else => false,
    };
}

fn variantDigestHex(variant: []const u8) [16]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(variant, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    return hex[0..16].*;
}

/// Directory name for an installation of `variant` (the raw variant string of
/// a `ModelRef`, including any `@revision`). `auto` maps to `default`; other
/// variants keep their spelling with unsafe bytes percent-encoded, which keeps
/// the mapping injective. Very long variants keep a readable prefix plus a
/// digest of the full string.
pub fn installNameAlloc(allocator: std.mem.Allocator, variant: []const u8) ![]u8 {
    if (std.mem.eql(u8, variant, "auto")) return allocator.dupe(u8, default_install_name);
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(allocator);
    for (variant, 0..) |c, i| {
        // Reserve the literal `default` for the auto selection.
        const force = i == 0 and std.mem.eql(u8, variant, default_install_name);
        if (!force and isPlainByte(c, i == 0)) {
            try out.append(allocator, c);
        } else {
            try out.print(allocator, "%{X:0>2}", .{c});
        }
    }
    if (out.items.len == 0) try out.appendSlice(allocator, "%00");
    if (out.items.len > max_install_name_len) {
        out.shrinkRetainingCapacity(max_install_name_len);
        // Never end inside a percent escape.
        while (out.items.len > 0 and std.mem.indexOfScalar(u8, out.items[out.items.len -| 2..], '%') != null) out.shrinkRetainingCapacity(out.items.len - 1);
        try out.print(allocator, "~{s}", .{variantDigestHex(variant)});
    }
    return out.toOwnedSlice(allocator);
}

pub fn repoDirAlloc(allocator: std.mem.Allocator, models_dir: []const u8, owner: []const u8, name: []const u8) ![]u8 {
    return std.fs.path.join(allocator, &.{ models_dir, owner, name });
}

/// Installation directory for `owner/name:variant`.
pub fn installDirAlloc(allocator: std.mem.Allocator, models_dir: []const u8, owner: []const u8, name: []const u8, variant: []const u8) ![]u8 {
    const install = try installNameAlloc(allocator, variant);
    defer allocator.free(install);
    return std.fs.path.join(allocator, &.{ models_dir, owner, name, install });
}

/// Fallback when the primary name is occupied by a different variant, which
/// can only happen on a case-insensitive filesystem (`Q4_K_M` vs `q4_k_m`).
pub fn alternateInstallDirAlloc(allocator: std.mem.Allocator, models_dir: []const u8, owner: []const u8, name: []const u8, variant: []const u8) ![]u8 {
    const install = try installNameAlloc(allocator, variant);
    defer allocator.free(install);
    const leaf = try std.fmt.allocPrint(allocator, "{s}~{s}", .{ install, variantDigestHex(variant) });
    defer allocator.free(leaf);
    return std.fs.path.join(allocator, &.{ models_dir, owner, name, leaf });
}

/// Pre-container location used by earlier releases.
pub fn legacyInstallDirAlloc(allocator: std.mem.Allocator, models_dir: []const u8, owner: []const u8, name: []const u8, variant: []const u8) ![]u8 {
    if (std.mem.eql(u8, variant, "auto")) return repoDirAlloc(allocator, models_dir, owner, name);
    const digest = variantDigestHex(variant);
    return std.fmt.allocPrint(allocator, "{s}/{s}/{s}{s}{s}", .{ models_dir, owner, name, legacy_variant_marker, digest });
}

/// `candidate` is a legacy explicit-variant leaf of `requested_name`:
/// `<name>--antfly-<16 lowercase hex>`.
pub fn isLegacyVariantLeaf(requested_name: []const u8, candidate: []const u8) bool {
    if (!std.mem.startsWith(u8, candidate, requested_name) or
        candidate.len != requested_name.len + legacy_variant_marker.len + 16 or
        !std.mem.eql(u8, candidate[requested_name.len..][0..legacy_variant_marker.len], legacy_variant_marker))
    {
        return false;
    }
    for (candidate[candidate.len - 16 ..]) |char| {
        if (!std.ascii.isDigit(char) and !(char >= 'a' and char <= 'f')) return false;
    }
    return true;
}

fn hasPublicationMarker(io: std.Io, dir: std.Io.Dir, sub_path: []const u8) bool {
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    for ([_][]const u8{ managed_receipt.complete_filename, managed_receipt.plan_filename, managed_receipt.in_progress_filename }) |marker| {
        const path = if (sub_path.len == 0) marker else std.fmt.bufPrint(&buf, "{s}/{s}", .{ sub_path, marker }) catch continue;
        dir.access(io, path, .{}) catch continue;
        return true;
    }
    return false;
}

/// True when `path` is a repository container: it holds no model content of
/// its own (no top-level regular files, no publication markers) and at least
/// one child directory is a managed installation. Legacy flat installations
/// always have top-level files or a receipt, so they never qualify, even when
/// an installation subdirectory is named like model content (`onnx`).
pub fn isInstallContainer(io: std.Io, path: []const u8) bool {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return false;
    defer dir.close(io);
    if (hasPublicationMarker(io, dir, "")) return false;
    var it = dir.iterate();
    var has_install = false;
    while (it.next(io) catch return false) |entry| {
        if (entry.name.len == 0 or entry.name[0] == '.') continue;
        switch (entry.kind) {
            .directory => {
                if (!has_install and hasPublicationMarker(io, dir, entry.name)) has_install = true;
            },
            .sym_link, .unknown => {},
            else => return false,
        }
    }
    return has_install;
}

/// True when `path` holds model content directly: the shape of a legacy
/// flat installation (or a hand-placed model) rather than a container.
pub fn hasFlatContent(io: std.Io, path: []const u8) bool {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return false;
    defer dir.close(io);
    if (hasPublicationMarker(io, dir, "")) return true;
    var it = dir.iterate();
    while (it.next(io) catch return false) |entry| {
        if (entry.name.len == 0 or entry.name[0] == '.') continue;
        if (entry.kind == .file) return true;
    }
    return false;
}

test "install names are readable, distinct, and filesystem safe" {
    const a = std.testing.allocator;
    const cases = [_]struct { variant: []const u8, expected: []const u8 }{
        .{ .variant = "auto", .expected = "default" },
        .{ .variant = "gguf", .expected = "gguf" },
        .{ .variant = "onnx@release/v2", .expected = "onnx@release%2Fv2" },
        .{ .variant = "@main", .expected = "@main" },
        .{ .variant = "default", .expected = "%64efault" },
        .{ .variant = "a%b", .expected = "a%25b" },
    };
    for (cases) |case| {
        const got = try installNameAlloc(a, case.variant);
        defer a.free(got);
        try std.testing.expectEqualStrings(case.expected, got);
    }
    const colon = try installNameAlloc(a, "gguf:Q4_K_M");
    defer a.free(colon);
    try std.testing.expectEqualStrings(if (builtin.os.tag == .windows) "gguf%3AQ4_K_M" else "gguf:Q4_K_M", colon);

    var long: [400]u8 = @splat('q');
    const truncated = try installNameAlloc(a, &long);
    defer a.free(truncated);
    try std.testing.expect(truncated.len <= max_install_name_len + 17);
    try std.testing.expect(std.mem.indexOfScalar(u8, truncated, '~') != null);
}

test "legacy variant leaves keep their historical spelling" {
    const a = std.testing.allocator;
    const legacy = try legacyInstallDirAlloc(a, "/m", "owner", "model", "gguf");
    defer a.free(legacy);
    try std.testing.expect(std.mem.startsWith(u8, legacy, "/m/owner/model--antfly-"));
    try std.testing.expect(isLegacyVariantLeaf("model", std.fs.path.basename(legacy)));
    const auto = try legacyInstallDirAlloc(a, "/m", "owner", "model", "auto");
    defer a.free(auto);
    try std.testing.expectEqualStrings("/m/owner/model", auto);
    const current = try installDirAlloc(a, "/m", "owner", "model", "auto");
    defer a.free(current);
    try std.testing.expectEqualStrings("/m/owner/model/default", current);
}

test "containers are distinguished from flat installations" {
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const root = try std.fs.path.join(a, &.{ ".zig-cache", "tmp", tmp.sub_path[0..] });
    defer a.free(root);

    // Container whose only installation is named like model content.
    try tmp.dir.createDirPath(io, "repo/onnx");
    try tmp.dir.writeFile(io, .{ .sub_path = "repo/onnx/" ++ managed_receipt.complete_filename, .data = "{}" });
    try tmp.dir.createDirPath(io, "repo/.onnx.antfly-download-staging");
    // Legacy flat installation with a model subdirectory.
    try tmp.dir.createDirPath(io, "flat/onnx");
    try tmp.dir.writeFile(io, .{ .sub_path = "flat/config.json", .data = "{}" });
    // Hand-placed layout with no receipts anywhere.
    try tmp.dir.createDirPath(io, "unmanaged/onnx");

    const repo = try std.fs.path.join(a, &.{ root, "repo" });
    defer a.free(repo);
    const flat = try std.fs.path.join(a, &.{ root, "flat" });
    defer a.free(flat);
    const unmanaged = try std.fs.path.join(a, &.{ root, "unmanaged" });
    defer a.free(unmanaged);
    try std.testing.expect(isInstallContainer(io, repo));
    try std.testing.expect(!hasFlatContent(io, repo));
    try std.testing.expect(!isInstallContainer(io, flat));
    try std.testing.expect(hasFlatContent(io, flat));
    try std.testing.expect(!isInstallContainer(io, unmanaged));
}
