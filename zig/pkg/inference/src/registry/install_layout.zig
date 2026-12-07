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
//!     gguf%3AQ4_K_M/                           one installation per selection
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
const download = @import("download.zig");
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
        else => false,
    };
}

fn variantDigestHex(variant: []const u8) [16]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(variant, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    return hex[0..16].*;
}

fn reservedDeviceName(variant: []const u8) bool {
    const stem = variant[0 .. std.mem.indexOfScalar(u8, variant, '.') orelse variant.len];
    for ([_][]const u8{ "con", "aux", "nul", "prn" }) |name|
        if (std.ascii.eqlIgnoreCase(stem, name)) return true;
    return stem.len == 4 and stem[3] >= '1' and stem[3] <= '9' and
        (std.ascii.eqlIgnoreCase(stem[0..3], "com") or std.ascii.eqlIgnoreCase(stem[0..3], "lpt"));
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
    const escape_first = std.ascii.eqlIgnoreCase(variant, default_install_name) or reservedDeviceName(variant);
    for (variant, 0..) |c, i| {
        // Reserve the literal `default` for the auto selection.
        const force = (i == 0 and escape_first) or
            (c == '.' and (std.ascii.eqlIgnoreCase(variant[i..], ".gguf") or
                std.ascii.eqlIgnoreCase(variant[i..], ".onnx") or i + 1 == variant.len));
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
    const leaf = try std.fmt.allocPrint(allocator, "{s}{s}{s}", .{ name, legacy_variant_marker, digest });
    defer allocator.free(leaf);
    return std.fs.path.join(allocator, &.{ models_dir, owner, leaf });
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

/// True when `path` is a repository container: it has no publication markers
/// of its own and at least
/// one child directory is a managed installation. A README beside installations does not change their identity.
pub fn isInstallContainer(io: std.Io, path: []const u8) bool {
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return false;
    defer dir.close(io);
    if (hasPublicationMarker(io, dir, "")) return false;
    var it = dir.iterate();
    while (it.next(io) catch return false) |entry| {
        if (entry.name.len == 0 or entry.name[0] == '.') continue;
        switch (entry.kind) {
            .directory => {
                if (hasPublicationMarker(io, dir, entry.name)) return true;
            },
            else => {},
        }
    }
    return false;
}

/// True when `path` holds model content directly: the shape of a legacy
/// flat installation (or a hand-placed model) rather than a container.
pub fn hasFlatContent(io: std.Io, path: []const u8) bool {
    if (isInstallContainer(io, path)) return false;
    var dir = std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true }) catch return false;
    defer dir.close(io);
    if (hasPublicationMarker(io, dir, "")) return true;
    var it = dir.iterate();
    while (it.next(io) catch return false) |entry| {
        if (entry.name.len == 0 or entry.name[0] == '.') continue;
        if (entry.kind == .file or entry.kind == .sym_link) return true;
        if (entry.kind == .directory and std.mem.eql(u8, entry.name, "onnx") and
            !hasPublicationMarker(io, dir, entry.name)) return true;
    }
    return false;
}

pub const ModelRef = struct {
    owner: []const u8,
    name: []const u8,
    variant: []const u8, // auto, gguf, gguf:Q4_K_M, mmproj, onnx, f32, i8, safetensors, hybrid, etc.

    pub fn parse(ref: []const u8) !ModelRef {
        // Strip "hf:" prefix if present
        var input = ref;
        if (std.mem.startsWith(u8, input, "hf:")) {
            input = input[3..];
        }

        // Parse "owner/name:variant" or "owner/name"
        var variant: []const u8 = "auto";
        var name_part = input;

        if (std.mem.indexOfScalar(u8, input, ':')) |colon| {
            variant = input[colon + 1 ..];
            name_part = input[0..colon];
        } else if (std.mem.indexOfScalar(u8, input, '@')) |at| {
            variant = input[at..];
            name_part = input[0..at];
        }

        if (std.mem.indexOfScalar(u8, name_part, '/')) |slash| {
            const owner = name_part[0..slash];
            const name = name_part[slash + 1 ..];
            if (!hubRepoComponentIsSafe(owner) or
                !hubRepoComponentIsSafe(name) or
                !modelVariantIsSafe(variant))
            {
                return error.InvalidModelRef;
            }
            return .{ .owner = owner, .name = name, .variant = variant };
        }

        return error.InvalidModelRef;
    }
};

pub fn hubRepoComponentIsSafe(component: []const u8) bool {
    if (component.len == 0 or
        std.mem.eql(u8, component, ".") or
        std.mem.eql(u8, component, "..")) return false;
    for (component) |char| {
        if (!std.ascii.isAlphanumeric(char) and char != '-' and char != '_' and char != '.') return false;
    }
    return true;
}

pub fn modelVariantIsSafe(variant: []const u8) bool {
    if (variant.len == 0 or variant.len > 512) return false;
    const parts = download.parseVariantRevision(variant) catch return false;
    if (std.mem.indexOfAny(u8, parts.variant, "/\\") != null) return false;
    var components = std.mem.splitScalar(u8, parts.variant, ':');
    while (components.next()) |component| {
        if (component.len == 0 or std.mem.eql(u8, component, ".") or std.mem.eql(u8, component, "..")) return false;
        for (component) |byte| {
            if (byte < 0x20 or byte == 0x7f) return false;
        }
    }
    return true;
}

/// Return the install directory for a Hub reference:
/// `<models>/<owner>/<name>/<install>` (see install_layout.zig). Every
/// selection is its own installation, so formats, quantizations and revisions
/// coexist and are never mistaken for one another; the variant-less `auto`
/// selection is `default`.
pub fn modelInstallDirAlloc(
    allocator: std.mem.Allocator,
    models_dir: []const u8,
    ref: ModelRef,
) ![]u8 {
    return installDirAlloc(allocator, models_dir, ref.owner, ref.name, ref.variant);
}

/// Location earlier releases used for `ref`: `<owner>/<name>` for `auto` and
/// `<owner>/<name>--antfly-<hash>` otherwise. Still resolved until migrated.
pub fn legacyModelInstallDirAlloc(
    allocator: std.mem.Allocator,
    models_dir: []const u8,
    ref: ModelRef,
) ![]u8 {
    return legacyInstallDirAlloc(allocator, models_dir, ref.owner, ref.name, ref.variant);
}

pub const Location = enum {
    primary,
    alternate,
    legacy,

    pub fn path(self: Location, allocator: std.mem.Allocator, models_dir: []const u8, ref: ModelRef) ![]u8 {
        return switch (self) {
            .primary => modelInstallDirAlloc(allocator, models_dir, ref),
            .alternate => alternateInstallDirAlloc(allocator, models_dir, ref.owner, ref.name, ref.variant),
            .legacy => legacyModelInstallDirAlloc(allocator, models_dir, ref),
        };
    }
};

/// The directory a pull of `ref` installs into. A hand-placed model directly
/// at `<owner>/<name>` cannot become a container, so pulls there keep the
/// legacy locations. A primary name already held by a different variant (only
/// possible on a case-insensitive filesystem) uses the digest-qualified name.
pub fn pullInstallDirAlloc(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, ref: ModelRef) ![]u8 {
    const repo = try repoDirAlloc(allocator, models_dir, ref.owner, ref.name);
    defer allocator.free(repo);
    if (hasFlatContent(io, repo)) return legacyModelInstallDirAlloc(allocator, models_dir, ref);
    const alternate = try alternateInstallDirAlloc(allocator, models_dir, ref.owner, ref.name, ref.variant);
    errdefer allocator.free(alternate);
    if (try download.pathExists(std.Io.Dir.cwd(), io, alternate)) return alternate;
    const primary = try modelInstallDirAlloc(allocator, models_dir, ref);
    errdefer allocator.free(primary);
    if (try receiptMatch(allocator, io, primary, ref) == .different) {
        allocator.free(primary);
        return alternate;
    }
    allocator.free(alternate);
    return primary;
}

const LockedDestination = struct {
    path: []u8,
    lock: std.Io.File,

    pub fn deinit(self: LockedDestination, allocator: std.mem.Allocator, io: std.Io) void {
        self.lock.close(io);
        allocator.free(self.path);
    }
};

pub fn lockPullDestination(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, ref: ModelRef) !LockedDestination {
    while (true) {
        const path = try pullInstallDirAlloc(allocator, io, models_dir, ref);
        errdefer allocator.free(path);
        try std.Io.Dir.cwd().createDirPath(io, std.fs.path.dirname(path).?);
        const lock_path = try download.managedModelLockPathAlloc(allocator, path);
        defer allocator.free(lock_path);
        const lock = try std.Io.Dir.cwd().createFile(io, lock_path, .{ .truncate = false, .lock = .exclusive });
        errdefer lock.close(io);
        // A case-equivalent variant may have published while we waited.
        const current = try pullInstallDirAlloc(allocator, io, models_dir, ref);
        defer allocator.free(current);
        if (std.mem.eql(u8, current, path)) return .{ .path = path, .lock = lock };
        lock.close(io);
        allocator.free(path);
    }
}

/// Fast path for bare Hub names. A directory named default can also belong
/// to another repository or contain a manually provisioned model.
pub fn managedDefaultDirAlloc(allocator: std.mem.Allocator, io: std.Io, models_dir: []const u8, selector: []const u8) !?[]u8 {
    const ref = ModelRef.parse(selector) catch return null;
    if (!std.mem.eql(u8, ref.variant, "auto")) return null;
    const path = try modelInstallDirAlloc(allocator, models_dir, ref);
    errdefer allocator.free(path);
    if (try receiptMatch(allocator, io, path, ref) == .matching) return path;
    allocator.free(path);
    return null;
}

pub const ReceiptMatch = enum { matching, different, incomplete, unmanaged };

pub fn receiptMatch(allocator: std.mem.Allocator, io: std.Io, path: []const u8, ref: ModelRef) !ReceiptMatch {
    var receipt = (managed_receipt.loadValidated(allocator, io, path) catch |err| switch (err) {
        error.InvalidManagedDownload, error.IncompleteManagedDownload, error.ModelArtifactOutsideRoot, error.InvalidModelArtifactPath, error.IsDir, error.NotDir, error.StreamTooLong, error.SymLinkLoop => return .incomplete,
        else => return err,
    }) orelse return .unmanaged;
    defer receipt.deinit();
    return if (matchesRef(&receipt, ref)) .matching else .different;
}

pub fn matchesRef(receipt: *const managed_receipt.ValidatedReceipt, ref: ModelRef) bool {
    const source = receipt.parsed.value.source orelse return receipt.parsed.value.version == 1 and std.mem.eql(u8, ref.variant, "auto");
    return std.mem.eql(u8, source.owner, ref.owner) and std.mem.eql(u8, source.name, ref.name) and std.mem.eql(u8, source.variant, ref.variant);
}

test "install names are readable, distinct, and filesystem safe" {
    const a = std.testing.allocator;
    const cases = [_]struct { variant: []const u8, expected: []const u8 }{
        .{ .variant = "auto", .expected = "default" },
        .{ .variant = "gguf", .expected = "gguf" },
        .{ .variant = "onnx@release/v2", .expected = "onnx@release%2Fv2" },
        .{ .variant = "@main", .expected = "@main" },
        .{ .variant = "default", .expected = "%64efault" },
        .{ .variant = "weights.gguf", .expected = "weights%2Egguf" },
        .{ .variant = "CON.bin", .expected = "%43ON.bin" },
        .{ .variant = "speaker.onnx", .expected = "speaker%2Eonnx" },
        .{ .variant = "gguf:Q4", .expected = "gguf%3AQ4" },
        .{ .variant = "a%b", .expected = "a%25b" },
    };
    for (cases) |case| {
        const got = try installNameAlloc(a, case.variant);
        defer a.free(got);
        try std.testing.expectEqualStrings(case.expected, got);
    }
    const colon = try installNameAlloc(a, "gguf:Q4_K_M");
    defer a.free(colon);
    try std.testing.expectEqualStrings("gguf%3AQ4_K_M", colon);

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
