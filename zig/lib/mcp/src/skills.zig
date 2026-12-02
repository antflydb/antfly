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

//! Skills extension (`io.modelcontextprotocol/skills`). A skill is a
//! directory with `SKILL.md` at its root, served as plain resources under
//! `skill://<skill-path>/<file-path>`. Manifests list every file with its
//! sha256 digest and byte size, computed from the exact bytes served.

const std = @import("std");

pub const extension_id = "io.modelcontextprotocol/skills";
pub const uri_scheme = "skill://";
pub const skill_file_name = "SKILL.md";

/// Spec floor every host must accept; servers should stay at or below it.
pub const max_resources_per_skill = 512;
pub const max_bytes_per_skill = 16 * 1024 * 1024;
/// Agent Skills names: lowercase letters, digits and single hyphens.
pub const max_name_len = 64;
pub const max_description_len = 1024;

pub const FrontmatterField = struct {
    key: []const u8,
    value: []const u8,
};

pub const SkillFile = struct {
    /// Relative to the skill root, e.g. `references/QUERY.md`.
    path: []const u8,
    mime_type: []const u8 = "text/markdown",
    content: []const u8,
};

pub const Skill = struct {
    /// Path under `skill://`. Its final segment must equal `name`, so nested
    /// skills such as `antfly/extensions/memoryaf/memory` are allowed.
    path: []const u8,
    name: []const u8,
    description: []const u8,
    /// Extra string frontmatter fields, emitted after name and description.
    extra_frontmatter: []const FrontmatterField = &.{},
    /// SKILL.md body without frontmatter.
    body: []const u8,
    /// Supporting files. SKILL.md itself is generated and must not appear here.
    files: []const SkillFile = &.{},
};

/// A skill whose served bytes are fixed: SKILL.md is rendered once and every
/// file carries its digest. Owned by the allocator passed to `prepare`.
pub const PreparedSkill = struct {
    skill: Skill,
    skill_md: []u8,
    skill_md_digest: [71]u8,
    file_digests: [][71]u8,
    total_bytes: usize,

    pub fn deinit(self: *PreparedSkill, alloc: std.mem.Allocator) void {
        alloc.free(self.skill_md);
        alloc.free(self.file_digests);
        self.* = undefined;
    }

    pub fn skillMdUriAlloc(self: *const PreparedSkill, alloc: std.mem.Allocator) ![]u8 {
        return std.fmt.allocPrint(alloc, uri_scheme ++ "{s}/" ++ skill_file_name, .{self.skill.path});
    }

    pub fn fileUriAlloc(self: *const PreparedSkill, alloc: std.mem.Allocator, file_path: []const u8) ![]u8 {
        return std.fmt.allocPrint(alloc, uri_scheme ++ "{s}/{s}", .{ self.skill.path, file_path });
    }

    /// Resolve a `skill://` URI to the bytes and media type served for it.
    pub fn resolve(self: *const PreparedSkill, uri: []const u8) ?Resolved {
        if (!std.mem.startsWith(u8, uri, uri_scheme)) return null;
        const rest = uri[uri_scheme.len..];
        if (!std.mem.startsWith(u8, rest, self.skill.path)) return null;
        if (rest.len <= self.skill.path.len or rest[self.skill.path.len] != '/') return null;
        const file_path = rest[self.skill.path.len + 1 ..];
        if (std.mem.eql(u8, file_path, skill_file_name)) {
            return .{ .mime_type = "text/markdown", .content = self.skill_md, .digest = &self.skill_md_digest };
        }
        for (self.skill.files, self.file_digests) |file, *digest| {
            if (std.mem.eql(u8, file.path, file_path)) return .{ .mime_type = file.mime_type, .content = file.content, .digest = digest };
        }
        return null;
    }
};

pub const Resolved = struct {
    mime_type: []const u8,
    content: []const u8,
    digest: []const u8,
};

pub fn validName(name: []const u8) bool {
    if (name.len == 0 or name.len > max_name_len) return false;
    if (name[0] == '-' or name[name.len - 1] == '-') return false;
    var previous_hyphen = false;
    for (name) |byte| {
        const hyphen = byte == '-';
        if (hyphen and previous_hyphen) return false;
        if (!hyphen and !std.ascii.isLower(byte) and !std.ascii.isDigit(byte)) return false;
        previous_hyphen = hyphen;
    }
    return true;
}

fn validRelativePath(path: []const u8) bool {
    if (path.len == 0 or path.len > 512) return false;
    if (path[0] == '/' or path[path.len - 1] == '/') return false;
    var segments = std.mem.splitScalar(u8, path, '/');
    while (segments.next()) |segment| {
        if (segment.len == 0 or std.mem.eql(u8, segment, ".") or std.mem.eql(u8, segment, "..")) return false;
        for (segment) |byte| {
            if (byte < 0x21 or byte == 0x7f or byte == '\\' or byte == '?' or byte == '#' or byte == '%') return false;
        }
    }
    return true;
}

fn validFrontmatterKey(key: []const u8) bool {
    if (key.len == 0 or key.len > 64) return false;
    if (std.mem.eql(u8, key, "name") or std.mem.eql(u8, key, "description")) return false;
    for (key) |byte| if (!std.ascii.isAlphanumeric(byte) and byte != '-' and byte != '_') return false;
    return true;
}

pub fn digestString(out: *[71]u8, bytes: []const u8) void {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
    @memcpy(out[0..7], "sha256:");
    const hex = std.fmt.bytesToHex(hash, .lower);
    @memcpy(out[7..], &hex);
}

/// Render SKILL.md. String values are JSON-quoted, which is valid YAML, so a
/// description containing `:` or `#` cannot change the frontmatter shape.
pub fn renderSkillMdAlloc(alloc: std.mem.Allocator, skill: Skill) ![]u8 {
    var out: std.ArrayListUnmanaged(u8) = .empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "---\nname: ");
    try appendJsonString(alloc, &out, skill.name);
    try out.appendSlice(alloc, "\ndescription: ");
    try appendJsonString(alloc, &out, skill.description);
    for (skill.extra_frontmatter) |field| {
        try out.append(alloc, '\n');
        try out.appendSlice(alloc, field.key);
        try out.appendSlice(alloc, ": ");
        try appendJsonString(alloc, &out, field.value);
    }
    try out.appendSlice(alloc, "\n---\n\n");
    try out.appendSlice(alloc, std.mem.trim(u8, skill.body, "\n"));
    try out.append(alloc, '\n');
    return out.toOwnedSlice(alloc);
}

fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), text: []const u8) !void {
    const encoded = try std.json.Stringify.valueAlloc(alloc, text, .{});
    defer alloc.free(encoded);
    try out.appendSlice(alloc, encoded);
}

pub const PrepareError = error{
    InvalidSkillName,
    InvalidSkillPath,
    InvalidSkillDescription,
    InvalidSkillFrontmatter,
    InvalidSkillFile,
    DuplicateSkillFile,
    SkillTooLarge,
} || std.mem.Allocator.Error;

pub fn prepare(alloc: std.mem.Allocator, skill: Skill) PrepareError!PreparedSkill {
    if (!validName(skill.name)) return error.InvalidSkillName;
    if (!validRelativePath(skill.path)) return error.InvalidSkillPath;
    const last_slash = std.mem.lastIndexOfScalar(u8, skill.path, '/');
    const last_segment = if (last_slash) |index| skill.path[index + 1 ..] else skill.path;
    if (!std.mem.eql(u8, last_segment, skill.name)) return error.InvalidSkillPath;
    if (skill.description.len == 0 or skill.description.len > max_description_len) return error.InvalidSkillDescription;
    var input_bytes = skill.body.len;
    for (skill.extra_frontmatter) |field| {
        if (!validFrontmatterKey(field.key)) return error.InvalidSkillFrontmatter;
        input_bytes +|= field.key.len +| field.value.len;
    }
    if (input_bytes > max_bytes_per_skill) return error.SkillTooLarge;
    if (skill.files.len + 1 > max_resources_per_skill) return error.SkillTooLarge;
    for (skill.files, 0..) |file, i| {
        input_bytes +|= file.content.len;
        if (input_bytes > max_bytes_per_skill) return error.SkillTooLarge;
        if (!validRelativePath(file.path) or std.mem.eql(u8, file.path, skill_file_name) or file.mime_type.len == 0) return error.InvalidSkillFile;
        for (skill.files[0..i]) |earlier| if (std.mem.eql(u8, earlier.path, file.path)) return error.DuplicateSkillFile;
    }

    const skill_md = try renderSkillMdAlloc(alloc, skill);
    errdefer alloc.free(skill_md);
    var total: usize = skill_md.len;
    for (skill.files) |file| total += file.content.len;
    if (total > max_bytes_per_skill) return error.SkillTooLarge;

    const file_digests = try alloc.alloc([71]u8, skill.files.len);
    errdefer alloc.free(file_digests);
    for (skill.files, file_digests) |file, *digest| digestString(digest, file.content);
    var prepared: PreparedSkill = .{
        .skill = skill,
        .skill_md = skill_md,
        .skill_md_digest = undefined,
        .file_digests = file_digests,
        .total_bytes = total,
    };
    digestString(&prepared.skill_md_digest, skill_md);
    return prepared;
}

/// Build one `Skill` entry for `skills/list` and `skills/get`.
pub fn manifestValue(alloc: std.mem.Allocator, prepared: *const PreparedSkill) !std.json.Value {
    var frontmatter = std.json.ObjectMap.empty;
    try frontmatter.put(alloc, "name", .{ .string = prepared.skill.name });
    try frontmatter.put(alloc, "description", .{ .string = prepared.skill.description });
    for (prepared.skill.extra_frontmatter) |field| try frontmatter.put(alloc, field.key, .{ .string = field.value });

    var resources = std.json.Array.init(alloc);
    try resources.append(try resourceEntry(alloc, try prepared.skillMdUriAlloc(alloc), &prepared.skill_md_digest, prepared.skill_md.len));
    for (prepared.skill.files, prepared.file_digests) |file, *digest| {
        try resources.append(try resourceEntry(alloc, try prepared.fileUriAlloc(alloc, file.path), digest, file.content.len));
    }

    var entry = std.json.ObjectMap.empty;
    try entry.put(alloc, "uri", .{ .string = try prepared.skillMdUriAlloc(alloc) });
    try entry.put(alloc, "frontmatter", .{ .object = frontmatter });
    try entry.put(alloc, "resources", .{ .array = resources });
    return .{ .object = entry };
}

fn resourceEntry(alloc: std.mem.Allocator, uri: []const u8, digest: []const u8, size: usize) !std.json.Value {
    var entry = std.json.ObjectMap.empty;
    try entry.put(alloc, "uri", .{ .string = uri });
    try entry.put(alloc, "digest", .{ .string = try alloc.dupe(u8, digest) });
    try entry.put(alloc, "size", .{ .integer = @intCast(size) });
    return .{ .object = entry };
}

test "skill names follow the Agent Skills naming rules" {
    try std.testing.expect(validName("antfly-retrieval"));
    try std.testing.expect(validName("a1"));
    try std.testing.expect(!validName("Antfly"));
    try std.testing.expect(!validName("-lead"));
    try std.testing.expect(!validName("trail-"));
    try std.testing.expect(!validName("double--hyphen"));
    try std.testing.expect(!validName(""));
}

test "prepared skills render quoted frontmatter and digest every served file" {
    const alloc = std.testing.allocator;
    var prepared = try prepare(alloc, .{
        .path = "antfly/antfly-retrieval",
        .name = "antfly-retrieval",
        .description = "Retrieve: context # from tables",
        .extra_frontmatter = &.{.{ .key = "license", .value = "Apache-2.0" }},
        .body = "\n# Retrieval\n\nUse query.\n",
        .files = &.{.{ .path = "references/HIERARCHY.md", .content = "hierarchy" }},
    });
    defer prepared.deinit(alloc);
    try std.testing.expectEqualStrings(
        "---\nname: \"antfly-retrieval\"\ndescription: \"Retrieve: context # from tables\"\nlicense: \"Apache-2.0\"\n---\n\n# Retrieval\n\nUse query.\n",
        prepared.skill_md,
    );
    const resolved = prepared.resolve("skill://antfly/antfly-retrieval/references/HIERARCHY.md").?;
    try std.testing.expectEqualStrings("hierarchy", resolved.content);
    try std.testing.expect(std.mem.startsWith(u8, resolved.digest, "sha256:"));
    try std.testing.expectEqual(@as(usize, 71), resolved.digest.len);
    try std.testing.expect(prepared.resolve("skill://antfly/antfly-retrieval/SKILL.md") != null);
    try std.testing.expect(prepared.resolve("skill://antfly/antfly-retrievalx/SKILL.md") == null);
    try std.testing.expect(prepared.resolve("skill://antfly/antfly-retrieval/missing.md") == null);
}

test "skill preparation rejects unsafe paths and mismatched names" {
    const alloc = std.testing.allocator;
    try std.testing.expectError(error.InvalidSkillPath, prepare(alloc, .{ .path = "other", .name = "skill", .description = "d", .body = "" }));
    try std.testing.expectError(error.InvalidSkillPath, prepare(alloc, .{ .path = "../skill", .name = "skill", .description = "d", .body = "" }));
    try std.testing.expectError(error.InvalidSkillFile, prepare(alloc, .{ .path = "skill", .name = "skill", .description = "d", .body = "", .files = &.{.{ .path = "a/../b", .content = "" }} }));
    try std.testing.expectError(error.InvalidSkillFile, prepare(alloc, .{ .path = "skill", .name = "skill", .description = "d", .body = "", .files = &.{.{ .path = "SKILL.md", .content = "" }} }));
    try std.testing.expectError(error.InvalidSkillFrontmatter, prepare(alloc, .{ .path = "skill", .name = "skill", .description = "d", .body = "", .extra_frontmatter = &.{.{ .key = "name", .value = "x" }} }));
}
