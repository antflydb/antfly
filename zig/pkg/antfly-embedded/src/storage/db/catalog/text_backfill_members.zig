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

//! Project a physical scan into the same logical artifact rows as replay.
//! Keep only the current producer's selection and key scratch. Payloads
//! come from the scan, with no secondary seek per unit or chunk.
const std = @import("std");
const keys = @import("../../internal_keys.zig");
const Txn = @import("../../docstore.zig").DocStore.Txn;
const chunks = @import("../artifact_chunk_manifest.zig");
const generations = @import("../artifact_chunk_generation.zig");
const extraction = @import("../artifact_extraction_generation.zig");
const Members = @This();
const Buffer = std.ArrayListUnmanaged(u8);

pub const Input = struct { key: []const u8, value: []const u8 };

allocator: std.mem.Allocator,
txn: *Txn,
scope: Buffer = .empty,
selected: ?@import("../artifact_publication.zig").Digest = null,
count: u32 = 0,
logical: Buffer = .empty,
units: extraction.PublishedUnits = .{},

pub fn deinit(self: *Members) void {
    self.units.deinit();
    self.scope.deinit(self.allocator);
    self.logical.deinit(self.allocator);
}

fn changeScope(self: *Members, scope: []const u8) !void {
    self.units.deinit();
    self.scope.clearRetainingCapacity();
    try self.scope.appendSlice(self.allocator, scope);
    self.selected = null;
}

/// Even an empty generation hides the old physical tail. A pre-30
/// physical replacement may in turn supersede a private directory.
pub fn legacyVisible(self: *Members, key: []const u8, raw: []const u8) !bool {
    if (keys.isDocumentUnitArtifactRecordKey(key)) {
        if (!self.units.matches(key)) {
            // A cursor key is borrowed only for the current callback.
            try self.changeScope(key);
            try self.units.select(self.allocator, self.txn, self.scope.items, true);
        }
        return !self.units.unlisted(key) and self.units.reader.?.selected == null;
    }
    if (!keys.isChunkArtifactRecordKey(key)) return true;
    const member = keys.mediaWindowParent(key);
    const prefix = member[0 .. member.len - 4];
    if (!std.mem.eql(u8, self.scope.items, prefix)) {
        try self.changeScope(prefix);
        const scope = (try chunks.keyForMemberAlloc(self.allocator, member)).?;
        defer self.allocator.free(scope);
        try self.selectChunks(scope);
    }
    return self.selected == null and try isText(self.allocator, raw, true);
}

/// Both physical and immutable text inputs follow the publication MIME
/// rule. Stop at the metadata field before the potentially large payload.
/// Rows from before chunk MIME metadata was written retain their old route.
fn isText(a: std.mem.Allocator, raw: []const u8, legacy: bool) !bool {
    var scanner = std.json.Scanner.initCompleteInput(a, raw);
    defer scanner.deinit();
    if (try scanner.next() != .object_begin) return error.ArtifactCatalogCorrupt;
    while (try scanner.peekNextTokenType() != .object_end) {
        if (try stringEquals(&scanner, a, "_mime_type")) return stringEquals(&scanner, a, "text/plain");
        try scanner.skipValue();
    }
    if (legacy) return true;
    return error.ArtifactCatalogCorrupt;
}

fn stringEquals(scanner: *std.json.Scanner, a: std.mem.Allocator, expected: []const u8) !bool {
    if (try scanner.peekNextTokenType() != .string) return error.ArtifactCatalogCorrupt;
    const token = try scanner.nextAlloc(a, .alloc_if_needed);
    defer if (token == .allocated_string) a.free(token.allocated_string);
    return switch (token) {
        .string => |value| std.mem.eql(u8, value, expected),
        .allocated_string => |value| std.mem.eql(u8, value, expected),
        else => error.ArtifactCatalogCorrupt,
    };
}

fn selectChunks(self: *Members, scope: []const u8) !void {
    var read = try self.txn.openReadScope(self.allocator);
    defer read.close();
    var view = try generations.View(@TypeOf(read)).open(self.allocator, &read, scope) orelse return;
    defer view.deinit();
    self.selected = view.plan.spec.id();
    self.count = view.plan.spec.output.count;
}

fn selectUnits(self: *Members, row: Row) !void {
    const a = self.allocator;
    const doc = try keys.decodeBodyAlloc(a, row.scope[1 .. row.kind - 2]);
    defer a.free(doc);
    const producer = try keys.decodeBodyAlloc(a, row.scope[row.kind + 1 .. row.scope.len - 2]);
    defer a.free(producer);
    var reader = try extraction.UnitReader.open(a, self.txn, doc, producer);
    defer reader.deinit();
    if (try reader.bindPublished(doc, producer) != .current) return;
    const view = reader.selected orelse return;
    self.selected = view.plan.core.spec.id();
    self.count = view.plan.core.spec.output.count;
}

pub const Row = @import("../artifact_generation_scope.zig").Row;

/// Returned bytes borrow the current scan row and a reusable logical key.
/// Preserve encoded document, producer and optional chunk-unit components.
pub fn project(self: *Members, row: Row, raw: []const u8) !?Input {
    const a = self.allocator;
    if (!std.mem.eql(u8, self.scope.items, row.scope)) {
        try self.changeScope(row.scope);
        switch (row.family) {
            .extraction => try self.selectUnits(row),
            .chunks => {
                self.scope.items[row.kind] = keys.producer_stream_manifest_kind;
                defer self.scope.items[row.kind] = keys.producer_generation_row_kind;
                try self.selectChunks(self.scope.items);
            },
        }
    }
    const active = self.selected orelse return null;
    if (!std.mem.eql(u8, &active, row.generation)) return null;
    if (row.ordinal >= self.count) return error.ArtifactCatalogCorrupt;
    self.logical.clearRetainingCapacity();
    try self.logical.appendSlice(a, row.scope[0..row.kind]);
    try self.logical.append(a, keys.artifact_kind);
    try keys.appendEncodedComponent(&self.logical, a, if (row.family == .chunks) "chunk" else "asset");
    try self.logical.appendSlice(a, row.scope[row.kind + 1 ..]);
    switch (row.family) {
        .extraction => {
            if (row.ordinal == 0) return null;
            const entry = try extraction.decodeEntry(raw);
            if (entry.name.len < 2 or entry.name[0] != 1) return error.ArtifactCatalogCorrupt;
            try self.logical.append(a, keys.document_unit_record_kind);
            try keys.appendEncodedComponent(&self.logical, a, entry.name[1..]);
            return .{ .key = self.logical.items, .value = entry.value };
        },
        .chunks => {
            if (!try isText(a, raw, false)) return null;
            try self.logical.append(a, keys.chunk_record_kind);
            var ordinal: [4]u8 = undefined;
            std.mem.writeInt(u32, &ordinal, row.ordinal, .big);
            try self.logical.appendSlice(a, &ordinal);
            return .{ .key = self.logical.items, .value = raw };
        },
    }
}
