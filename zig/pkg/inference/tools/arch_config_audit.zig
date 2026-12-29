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

//! Rejects `ArchConfig` tag inequality (`arch_config != .gpt`) in inference
//! sources.
//!
//! A family excluded from a `-Ddev-architectures` build has a `noreturn`
//! `ArchConfig` payload, and Zig 0.17 folds `value != .tag` to `false` for such
//! a tag (it should be `true`; `value == .tag` folds correctly to `false`). An
//! early return like `if (arch_config != .modern_bert) return null;` is then
//! skipped for every model, and the code after it reads the excluded payload:
//! a trap in Debug and undefined behavior in ReleaseFast. Full builds are
//! unaffected, so nothing else catches it. Compare the active tag instead:
//! `std.meta.activeTag(arch_config) != .modern_bert`.
//!
//! The check is syntactic: any `!=` against an `ArchType` tag literal fails
//! unless the other side ends in a field known to hold a plain enum.
//!
//! Usage: arch_config_audit <model_definition.zig> <source dir>...

const std = @import("std");
const Ast = std.zig.Ast;

/// Trailing field (or local) names of plain enums that share `ArchType` tag names.
const plain_enum_fields = [_][]const u8{
    "family",
    "encoder_family",
    "gliner_span_encoder_family",
    "embedding_style",
    "capability_profile",
    "parser_kind",
};

pub fn main(init: std.process.Init) !void {
    const allocator = std.heap.smp_allocator;
    const io = init.io;
    var args = std.process.Args.Iterator.init(init.minimal.args);
    _ = args.next();
    const definition_path = args.next() orelse return usage();
    const cwd = std.Io.Dir.cwd();
    const definition = try cwd.readFileAlloc(io, definition_path, allocator, .limited(8 * 1024 * 1024));
    const tags = try archTypeTags(allocator, definition);

    var findings: usize = 0;
    var roots: usize = 0;
    while (args.next()) |root| {
        roots += 1;
        var directory = try cwd.openDir(io, root, .{ .iterate = true });
        defer directory.close(io);
        var walker = try directory.walk(allocator);
        defer walker.deinit();
        while (try walker.next(io)) |entry| {
            if (entry.kind != .file or !std.mem.endsWith(u8, entry.path, ".zig")) continue;
            const bytes = try directory.readFileAlloc(io, entry.path, allocator, .limited(64 * 1024 * 1024));
            defer allocator.free(bytes);
            const source = try allocator.dupeSentinel(u8, bytes, 0);
            defer allocator.free(source);
            findings += try auditSource(allocator, source, tags, root, entry.path);
        }
    }
    if (roots == 0) return usage();
    if (findings != 0) {
        std.debug.print(
            \\{d} ArchConfig tag inequality comparison(s) found. In a -Ddev-architectures build,
            \\Zig 0.17 folds `value != .tag` to false when the tag's payload is noreturn, so the
            \\guard is skipped and the excluded payload is read. Write
            \\`std.meta.activeTag(value) != .tag` instead (see tools/arch_config_audit.zig).
            \\
        , .{findings});
        std.process.exit(1);
    }
}

fn usage() error{InvalidArguments} {
    std.debug.print("usage: arch_config_audit <model_definition.zig> <source dir>...\n", .{});
    return error.InvalidArguments;
}

/// Field names of `pub const ArchType = enum { ... };`.
fn archTypeTags(allocator: std.mem.Allocator, definition: []const u8) ![]const []const u8 {
    const marker = "pub const ArchType = enum {";
    const start = (std.mem.indexOf(u8, definition, marker) orelse return error.ArchTypeNotFound) + marker.len;
    const end = start + (std.mem.indexOf(u8, definition[start..], "};") orelse return error.ArchTypeNotFound);
    var tags: std.ArrayList([]const u8) = .empty;
    var fields = std.mem.tokenizeAny(u8, definition[start..end], ", \t\r\n");
    while (fields.next()) |field| try tags.append(allocator, field);
    if (tags.items.len == 0) return error.ArchTypeNotFound;
    return tags.toOwnedSlice(allocator);
}

fn auditSource(allocator: std.mem.Allocator, source: [:0]const u8, tags: []const []const u8, root: []const u8, path: []const u8) !usize {
    var tree = try Ast.parse(allocator, source, .{});
    defer tree.deinit(allocator);
    if (tree.errors.len != 0) return 0; // the compiler reports syntax errors
    var findings: usize = 0;
    for (0..tree.nodes.len) |index| {
        const node: Ast.Node.Index = @fromBackingInt(@intCast(index));
        if (tree.nodeTag(node) != .bang_equal) continue;
        const lhs, const rhs = tree.nodeData(node).node_and_node;
        const other = if (archTag(&tree, rhs, tags)) lhs else if (archTag(&tree, lhs, tags)) rhs else continue;
        if (plainEnum(&tree, other)) continue;
        const location = tree.tokenLocation(0, tree.nodeMainToken(node));
        const span = tree.nodeToSpan(node);
        std.debug.print("{s}/{s}:{d}:{d}: ArchConfig tag inequality: {s}\n", .{ root, path, location.line + 1, location.column + 1, source[span.start..span.end] });
        findings += 1;
    }
    return findings;
}

fn archTag(tree: *const Ast, node: Ast.Node.Index, tags: []const []const u8) bool {
    if (tree.nodeTag(node) != .enum_literal) return false;
    const name = tree.tokenSlice(tree.nodeMainToken(node));
    for (tags) |tag| if (std.mem.eql(u8, tag, name)) return true;
    return false;
}

fn plainEnum(tree: *const Ast, node: Ast.Node.Index) bool {
    var current = node;
    while (true) switch (tree.nodeTag(current)) {
        .grouped_expression => current = tree.nodeData(current).node_and_token[0],
        .field_access, .identifier => {
            const name = tree.tokenSlice(if (tree.nodeTag(current) == .identifier) tree.nodeMainToken(current) else tree.nodeData(current).node_and_token[1]);
            for (plain_enum_fields) |field| if (std.mem.eql(u8, field, name)) return true;
            return false;
        },
        // `std.meta.activeTag(x)` and other calls yield plain values.
        .call, .call_comma, .call_one, .call_one_comma => return true,
        else => return false,
    };
}
