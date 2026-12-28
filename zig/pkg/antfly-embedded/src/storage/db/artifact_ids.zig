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
const Allocator = std.mem.Allocator;
const types = @import("types.zig");
const internal_keys = @import("../internal_keys.zig");

const public_id_prefix = "af1:";

/// Whether `key` is spelled as a public artifact id (not that it decodes).
pub fn isPublicArtifactId(key: []const u8) bool {
    return std.mem.startsWith(u8, key, public_id_prefix);
}

pub const graphArtifactRef = possibleArtifactRef;

/// In mixed namespaces even a malformed "af1:" key can be a literal document.
pub fn possibleArtifactRef(alloc: Allocator, key: []const u8) !?types.ArtifactRef {
    return decodeArtifactPublicIdAlloc(alloc, key) catch |err| switch (err) {
        error.OutOfMemory => error.OutOfMemory,
        else => null,
    };
}

pub const PublicIdentity = struct {
    id: []u8,
    artifact_ref: ?types.ArtifactRef = null,

    pub fn deinit(self: *PublicIdentity, alloc: Allocator) void {
        alloc.free(self.id);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const EmbeddingArtifactIdentity = struct {
    embedding_name: []u8,
    doc_key: []u8,
    parent_doc_key: ?[]u8 = null,
    source_artifact_name: ?[]u8 = null,
    unit_id: ?[]u8 = null,
    chunk_id: ?u32 = null,

    pub const DocumentKeys = struct { doc_key: []u8, parent_doc_key: ?[]u8 };

    /// Move independently owned document keys; remaining metadata stays with self.
    pub fn takeDocumentKeys(self: *EmbeddingArtifactIdentity) DocumentKeys {
        const keys: DocumentKeys = .{ .doc_key = self.doc_key, .parent_doc_key = self.parent_doc_key };
        self.doc_key = &.{};
        self.parent_doc_key = null;
        return keys;
    }

    pub fn deinit(self: *EmbeddingArtifactIdentity, alloc: Allocator) void {
        alloc.free(self.embedding_name);
        alloc.free(self.doc_key);
        if (self.parent_doc_key) |parent_doc_key| alloc.free(parent_doc_key);
        if (self.source_artifact_name) |source_artifact_name| alloc.free(source_artifact_name);
        if (self.unit_id) |unit_id| alloc.free(unit_id);
        self.* = undefined;
    }
};

const DecodedInternalComponent = struct {
    value: []u8,
    next: usize,
};

/// Internal member keys carry the source even when the hit has no stored
/// fields. A public-looking id alone is also a legal ordinary document id.
pub fn memberDocumentIdAlloc(alloc: Allocator, key: []const u8) !?[]u8 {
    if (!internal_keys.isChunkArtifactRecordKey(key) and
        !internal_keys.isAssetArtifactKey(key) and
        !internal_keys.isDocumentUnitArtifactRecordKey(key)) return null;
    return internal_keys.decodeDocumentComponentAlloc(alloc, key);
}

pub fn resolvePublicHitIdentityAlloc(alloc: Allocator, key: []const u8) !PublicIdentity {
    if (try internal_keys.decodeStoredDocumentRowKeyAlloc(alloc, key)) |doc_id| {
        return .{ .id = doc_id };
    }
    if (try decodeArtifactRefAlloc(alloc, key)) |artifact_ref| {
        errdefer {
            var owned = artifact_ref;
            owned.deinit(alloc);
        }
        return .{
            .id = try artifactPublicIdAlloc(alloc, artifact_ref),
            .artifact_ref = artifact_ref,
        };
    }
    return .{ .id = try alloc.dupe(u8, key) };
}

pub fn resolvePublicArtifactIdentityAlloc(alloc: Allocator, key: []const u8) !PublicIdentity {
    var resolved = try resolvePublicHitIdentityAlloc(alloc, key);
    errdefer resolved.deinit(alloc);
    if (resolved.artifact_ref == null) return error.InvalidInternalUserKey;
    return resolved;
}

pub fn decodeEmbeddingArtifactIdentityAlloc(alloc: Allocator, key: []const u8) !?EmbeddingArtifactIdentity {
    if (internal_keys.isDerivedEmbeddingArtifactKey(key)) {
        const base_key = (try internal_keys.derivedEmbeddingBaseKeyAlloc(alloc, key)) orelse return null;
        // Establish one owner immediately, including partially initialized state.
        var identity = EmbeddingArtifactIdentity{ .embedding_name = &.{}, .doc_key = base_key };
        errdefer identity.deinit(alloc);
        if (base_key.len >= key.len or key[base_key.len] != internal_keys.derived_embedding_kind) return error.InvalidInternalUserKey;
        const embedding_name_component = (try decodeInternalKeyComponentAlloc(alloc, key, base_key.len + 1)) orelse return error.InvalidInternalUserKey;
        identity.embedding_name = embedding_name_component.value;
        if (embedding_name_component.next != key.len) return error.InvalidInternalUserKey;
        identity.parent_doc_key = (try internal_keys.decodeDocumentComponentAlloc(alloc, base_key)) orelse return error.InvalidInternalUserKey;

        if (try decodeChunkArtifactSourceAlloc(alloc, base_key)) |source| {
            identity.source_artifact_name = source.name;
            identity.chunk_id = source.chunk_id;
            identity.unit_id = source.unit_id;
        }

        return identity;
    }

    var artifact_ref = (try decodeArtifactRefAlloc(alloc, key)) orelse return null;
    defer artifact_ref.deinit(alloc);
    if (artifact_ref.kind != .embedding) return null;

    var identity = EmbeddingArtifactIdentity{
        .embedding_name = try alloc.dupe(u8, artifact_ref.name),
        .doc_key = &.{},
    };
    errdefer identity.deinit(alloc);

    if (artifact_ref.source) |source| {
        identity.source_artifact_name = try alloc.dupe(u8, source.name);
        identity.chunk_id = source.chunk_id;
        identity.unit_id = if (source.unit_id) |unit_id| try alloc.dupe(u8, unit_id) else null;
        switch (source.kind) {
            .chunk => {
                const chunk_id = source.chunk_id orelse return error.InvalidInternalUserKey;
                identity.parent_doc_key = try alloc.dupe(u8, artifact_ref.document_id);
                identity.doc_key = try internalKeyForArtifactRefAlloc(alloc, .{ .document_id = artifact_ref.document_id, .name = source.name, .kind = .chunk, .chunk_id = chunk_id, .unit_id = source.unit_id, .window_index = source.window_index });
            },
            .asset, .embedding => {
                identity.doc_key = try alloc.dupe(u8, artifact_ref.document_id);
            },
        }
    } else {
        identity.doc_key = try alloc.dupe(u8, artifact_ref.document_id);
    }

    return identity;
}

const DecodedChunkArtifactSource = struct {
    name: []u8,
    chunk_id: ?u32 = null,
    window_index: ?u32 = null,
    unit_id: ?[]u8 = null,

    pub fn deinit(self: *DecodedChunkArtifactSource, alloc: Allocator) void {
        alloc.free(self.name);
        if (self.unit_id) |unit_id| alloc.free(unit_id);
        self.* = undefined;
    }
};

fn decodeChunkArtifactSourceAlloc(alloc: Allocator, key: []const u8) !?DecodedChunkArtifactSource {
    if (!internal_keys.isChunkArtifactRecordKey(key)) return null;
    const doc_term = internal_keys.findComponentTerminator(key, 1) orelse return error.InvalidInternalUserKey;
    var pos = doc_term + 2;
    if (pos >= key.len or key[pos] != internal_keys.artifact_kind) return error.InvalidInternalUserKey;
    pos += 1;

    const type_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
    defer alloc.free(type_component.value);
    if (!std.mem.eql(u8, type_component.value, "chunk")) return error.InvalidInternalUserKey;
    pos = type_component.next;

    const name_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
    errdefer alloc.free(name_component.value);
    pos = name_component.next;

    var unit_id: ?[]u8 = null;
    errdefer if (unit_id) |owned| alloc.free(owned);
    if (pos < key.len and key[pos] == internal_keys.document_unit_record_kind) {
        pos += 1;
        const unit_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
        unit_id = unit_component.value;
        pos = unit_component.next;
    }

    if (!internal_keys.isChunkArtifactRecordKey(key)) return error.InvalidInternalUserKey;
    const chunk_bytes: *const [@sizeOf(u32)]u8 = @ptrCast(key[pos + 1 .. pos + 1 + @sizeOf(u32)].ptr);
    return .{
        .name = name_component.value,
        .chunk_id = std.mem.readInt(u32, chunk_bytes, .big),
        .window_index = internal_keys.mediaWindowIndex(key),
        .unit_id = unit_id,
    };
}

pub fn decodeArtifactRefAlloc(alloc: Allocator, key: []const u8) !?types.ArtifactRef {
    if (!internal_keys.isInternalUserKey(key)) return null;

    const doc_term = internal_keys.findComponentTerminator(key, 1) orelse return null;
    var pos = doc_term + 2;
    if (pos >= key.len or key[pos] != internal_keys.artifact_kind) return null;
    pos += 1;

    const document_id = try internal_keys.decodeBodyAlloc(alloc, key[1..doc_term]);
    errdefer alloc.free(document_id);

    const type_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
    defer alloc.free(type_component.value);
    pos = type_component.next;

    const name_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
    pos = name_component.next;
    errdefer alloc.free(name_component.value);

    var source_chunk_id: ?u32 = null;
    var window_index: ?u32 = null;
    var source_unit_id: ?[]u8 = null;
    errdefer if (source_unit_id) |unit_id| alloc.free(unit_id);
    if (std.mem.eql(u8, type_component.value, "asset") and pos < key.len and key[pos] == internal_keys.document_unit_record_kind) {
        pos += 1;
        const unit_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
        source_unit_id = unit_component.value;
        pos = unit_component.next;
        if (pos == key.len) {
            return .{
                .document_id = document_id,
                .name = name_component.value,
                .kind = .asset,
                .unit_id = source_unit_id,
            };
        }
    } else if (std.mem.eql(u8, type_component.value, "chunk")) {
        if (pos < key.len and key[pos] == internal_keys.document_unit_record_kind) {
            pos += 1;
            const unit_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
            source_unit_id = unit_component.value;
            pos = unit_component.next;
        }
        if (pos + 1 + @sizeOf(u32) > key.len or key[pos] != internal_keys.chunk_record_kind) return error.InvalidInternalUserKey;
        const chunk_bytes: *const [@sizeOf(u32)]u8 = @ptrCast(key[pos + 1 .. pos + 1 + @sizeOf(u32)].ptr);
        source_chunk_id = std.mem.readInt(u32, chunk_bytes, .big);
        pos += 1 + @sizeOf(u32);
        if (pos < key.len and key[pos] == internal_keys.media_window_kind) {
            if (pos + 5 > key.len) return error.InvalidInternalUserKey;
            window_index = std.mem.readInt(u32, key[pos + 1 ..][0..4], .big);
            pos += 5;
        }
        if (pos == key.len) {
            return .{
                .document_id = document_id,
                .name = name_component.value,
                .kind = .chunk,
                .chunk_id = source_chunk_id,
                .window_index = window_index,
                .unit_id = source_unit_id,
            };
        }
    }

    if (pos == key.len) {
        return .{
            .document_id = document_id,
            .name = name_component.value,
            .kind = try decodeArtifactKind(type_component.value),
        };
    }

    if (key[pos] != internal_keys.derived_embedding_kind) return error.InvalidInternalUserKey;
    pos += 1;

    const derived_name_component = (try decodeInternalKeyComponentAlloc(alloc, key, pos)) orelse return error.InvalidInternalUserKey;
    errdefer alloc.free(derived_name_component.value);
    if (derived_name_component.next != key.len) return error.InvalidInternalUserKey;

    const source = types.ArtifactSourceRef{
        .kind = try decodeArtifactKind(type_component.value),
        .name = name_component.value,
        .chunk_id = source_chunk_id,
        .window_index = window_index,
        .unit_id = source_unit_id,
    };

    return .{
        .document_id = document_id,
        .name = derived_name_component.value,
        .kind = .embedding,
        .source = source,
    };
}

pub fn artifactPublicIdAlloc(alloc: Allocator, artifact_ref: types.ArtifactRef) ![]u8 {
    try validateArtifactRef(artifact_ref);

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.appendSlice(alloc, public_id_prefix);
    try out.appendSlice(alloc, artifactKindLabel(artifact_ref.kind));
    try out.append(alloc, ':');
    try appendBase64UrlComponent(alloc, &out, artifact_ref.document_id);
    try out.append(alloc, ':');
    try appendBase64UrlComponent(alloc, &out, artifact_ref.name);
    if (artifact_ref.chunk_id) |chunk_id| {
        try appendDecimalComponent(alloc, &out, chunk_id);
    }
    if (artifact_ref.window_index) |index| {
        try out.appendSlice(alloc, ":window");
        try appendDecimalComponent(alloc, &out, index);
    }
    if (artifact_ref.unit_id) |unit_id| {
        try out.appendSlice(alloc, ":unit:");
        try appendBase64UrlComponent(alloc, &out, unit_id);
    }
    if (artifact_ref.source) |source| {
        try out.appendSlice(alloc, ":from:");
        try out.appendSlice(alloc, artifactKindLabel(source.kind));
        try out.append(alloc, ':');
        try appendBase64UrlComponent(alloc, &out, source.name);
        if (source.chunk_id) |chunk_id| {
            try appendDecimalComponent(alloc, &out, chunk_id);
        }
        if (source.window_index) |index| {
            try out.appendSlice(alloc, ":window");
            try appendDecimalComponent(alloc, &out, index);
        }
        if (source.unit_id) |unit_id| {
            try out.appendSlice(alloc, ":unit:");
            try appendBase64UrlComponent(alloc, &out, unit_id);
        }
    }

    return try out.toOwnedSlice(alloc);
}

pub fn decodeArtifactPublicIdAlloc(alloc: Allocator, artifact_id: []const u8) !?types.ArtifactRef {
    if (!std.mem.startsWith(u8, artifact_id, public_id_prefix)) return null;

    var parts = std.mem.splitScalar(u8, artifact_id[public_id_prefix.len..], ':');
    const kind_raw = parts.next() orelse return error.InvalidArgument;
    const document_raw = parts.next() orelse return error.InvalidArgument;
    const name_raw = parts.next() orelse return error.InvalidArgument;

    var artifact_ref: types.ArtifactRef = blk: {
        const kind = try decodeArtifactKind(kind_raw);
        const document_id = try decodeBase64UrlComponentAlloc(alloc, document_raw);
        errdefer alloc.free(document_id);
        break :blk .{
            .document_id = document_id,
            .name = try decodeBase64UrlComponentAlloc(alloc, name_raw),
            .kind = kind,
        };
    };
    errdefer artifact_ref.deinit(alloc);

    if (artifact_ref.kind == .chunk) {
        const chunk_raw = parts.next() orelse return error.InvalidArgument;
        artifact_ref.chunk_id = try std.fmt.parseUnsigned(u32, chunk_raw, 10);
    }

    var marker = parts.next();
    if (artifact_ref.kind == .chunk and marker != null and std.mem.eql(u8, marker.?, "window")) {
        artifact_ref.window_index = try std.fmt.parseUnsigned(u32, parts.next() orelse return error.InvalidArgument, 10);
        marker = parts.next();
    }
    if ((artifact_ref.kind == .chunk or artifact_ref.kind == .asset) and marker != null and std.mem.eql(u8, marker.?, "unit")) {
        const unit_raw = parts.next() orelse return error.InvalidArgument;
        artifact_ref.unit_id = try decodeBase64UrlComponentAlloc(alloc, unit_raw);
        marker = parts.next();
    }

    if (marker) |value| {
        if (!std.mem.eql(u8, value, "from")) return error.InvalidArgument;

        const source_kind = parts.next() orelse return error.InvalidArgument;
        const source_name = parts.next() orelse return error.InvalidArgument;
        var source = types.ArtifactSourceRef{
            .kind = try decodeArtifactKind(source_kind),
            .name = try decodeBase64UrlComponentAlloc(alloc, source_name),
        };
        var source_owned = true;
        errdefer if (source_owned) source.deinit(alloc);

        if (source.kind == .chunk) {
            const source_chunk_raw = parts.next() orelse return error.InvalidArgument;
            source.chunk_id = try std.fmt.parseUnsigned(u32, source_chunk_raw, 10);
        }

        var source_marker = parts.next();
        if (source.kind == .chunk and source_marker != null and std.mem.eql(u8, source_marker.?, "window")) {
            source.window_index = try std.fmt.parseUnsigned(u32, parts.next() orelse return error.InvalidArgument, 10);
            source_marker = parts.next();
        }
        if ((source.kind == .chunk or source.kind == .asset) and source_marker != null and std.mem.eql(u8, source_marker.?, "unit")) {
            const source_unit_raw = parts.next() orelse return error.InvalidArgument;
            source.unit_id = try decodeBase64UrlComponentAlloc(alloc, source_unit_raw);
            source_marker = parts.next();
        }
        if (source_marker != null) return error.InvalidArgument;

        artifact_ref.source = source;
        source_owned = false;
    }

    try validateArtifactRef(artifact_ref);
    return artifact_ref;
}

pub fn internalKeyForArtifactRefAlloc(alloc: Allocator, artifact_ref: types.ArtifactRef) ![]u8 {
    try validateArtifactRef(artifact_ref);
    if (artifact_ref.window_index) |index| {
        var parent = artifact_ref;
        parent.window_index = null;
        const key = try internalKeyForArtifactRefAlloc(alloc, parent);
        defer alloc.free(key);
        return internal_keys.mediaWindowChildKeyAlloc(alloc, key, index);
    }

    return switch (artifact_ref.kind) {
        .chunk => if (artifact_ref.unit_id) |unit_id|
            internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, artifact_ref.document_id, artifact_ref.name, unit_id, artifact_ref.chunk_id.?)
        else
            internal_keys.chunkArtifactKeyAlloc(alloc, artifact_ref.document_id, artifact_ref.name, artifact_ref.chunk_id.?),
        .asset => if (artifact_ref.unit_id) |unit_id|
            internal_keys.documentUnitArtifactKeyAlloc(alloc, artifact_ref.document_id, artifact_ref.name, unit_id)
        else
            internal_keys.artifactNamedPrefixAlloc(alloc, artifact_ref.document_id, "asset", artifact_ref.name),
        .embedding => {
            if (artifact_ref.source) |source| {
                const base_ref = types.ArtifactRef{
                    .document_id = artifact_ref.document_id,
                    .name = source.name,
                    .kind = source.kind,
                    .chunk_id = source.chunk_id,
                    .unit_id = source.unit_id,
                    .window_index = source.window_index,
                    .source = null,
                };
                const base_key = try internalKeyForArtifactRefAlloc(alloc, base_ref);
                defer alloc.free(base_key);
                return internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, base_key, artifact_ref.name);
            }
            return internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, artifact_ref.document_id, artifact_ref.name);
        },
    };
}

fn decodeInternalKeyComponentAlloc(alloc: Allocator, key: []const u8, start: usize) !?DecodedInternalComponent {
    const term = internal_keys.findComponentTerminator(key, start) orelse return null;
    return .{
        .value = try internal_keys.decodeBodyAlloc(alloc, key[start..term]),
        .next = term + 2,
    };
}

fn decodeArtifactKind(raw_kind: []const u8) !types.ArtifactKind {
    if (std.mem.eql(u8, raw_kind, "chunk")) return .chunk;
    if (std.mem.eql(u8, raw_kind, "asset")) return .asset;
    if (std.mem.eql(u8, raw_kind, "embedding")) return .embedding;
    return error.InvalidInternalUserKey;
}

fn appendBase64UrlComponent(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
    const encoder = std.base64.url_safe_no_pad.Encoder;
    const encoded_len = encoder.calcSize(bytes.len);
    const start = out.items.len;
    try out.resize(alloc, start + encoded_len);
    _ = encoder.encode(out.items[start .. start + encoded_len], bytes);
}

fn appendDecimalComponent(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var buf: [16]u8 = undefined;
    const rendered = try std.fmt.bufPrint(&buf, ":{d}", .{value});
    try out.appendSlice(alloc, rendered);
}

fn decodeBase64UrlComponentAlloc(alloc: Allocator, encoded: []const u8) ![]u8 {
    const decoder = std.base64.url_safe_no_pad.Decoder;
    const decoded_len = try decoder.calcSizeForSlice(encoded);
    const out = try alloc.alloc(u8, decoded_len);
    errdefer alloc.free(out);
    try decoder.decode(out, encoded);
    return out;
}

fn artifactKindLabel(kind: types.ArtifactKind) []const u8 {
    return switch (kind) {
        .chunk => "chunk",
        .asset => "asset",
        .embedding => "embedding",
    };
}

fn validateArtifactRef(artifact_ref: types.ArtifactRef) !void {
    if (artifact_ref.window_index != null) if (artifact_ref.kind != .chunk) return error.InvalidArgument;
    if (artifact_ref.source) |source| if (source.window_index != null) if (source.kind != .chunk) return error.InvalidArgument;
    switch (artifact_ref.kind) {
        .chunk => {
            if (artifact_ref.chunk_id == null or artifact_ref.source != null) return error.InvalidArgument;
        },
        .asset => {
            if (artifact_ref.chunk_id != null or artifact_ref.source != null) return error.InvalidArgument;
        },
        .embedding => {
            if (artifact_ref.chunk_id != null or artifact_ref.unit_id != null) return error.InvalidArgument;
        },
    }

    if (artifact_ref.source) |source| {
        if (artifact_ref.kind != .embedding) return error.InvalidArgument;
        switch (source.kind) {
            .chunk => if (source.chunk_id == null) return error.InvalidArgument,
            .asset => if (source.chunk_id != null) return error.InvalidArgument,
            .embedding => if (source.chunk_id != null or source.unit_id != null) return error.InvalidArgument,
        }
    }
}

fn expectArtifactRefEqual(expected: types.ArtifactRef, actual: types.ArtifactRef) !void {
    try std.testing.expectEqualStrings(expected.document_id, actual.document_id);
    try std.testing.expectEqualStrings(expected.name, actual.name);
    try std.testing.expectEqual(expected.kind, actual.kind);
    try std.testing.expectEqual(expected.chunk_id, actual.chunk_id);
    try std.testing.expectEqual(expected.window_index, actual.window_index);
    if (expected.unit_id) |expected_unit_id| {
        const actual_unit_id = actual.unit_id orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualStrings(expected_unit_id, actual_unit_id);
    } else {
        try std.testing.expect(actual.unit_id == null);
    }
    if (expected.source) |expected_source| {
        const actual_source = actual.source orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(expected_source.kind, actual_source.kind);
        try std.testing.expectEqualStrings(expected_source.name, actual_source.name);
        try std.testing.expectEqual(expected_source.chunk_id, actual_source.chunk_id);
        if (expected_source.unit_id) |expected_unit_id| {
            const actual_unit_id = actual_source.unit_id orelse return error.TestUnexpectedResult;
            try std.testing.expectEqualStrings(expected_unit_id, actual_unit_id);
        } else {
            try std.testing.expect(actual_source.unit_id == null);
        }
    } else {
        try std.testing.expect(actual.source == null);
    }
}

test "artifact public id round trips chunk artifact refs" {
    const alloc = std.testing.allocator;

    var artifact_ref = types.ArtifactRef{
        .document_id = try alloc.dupe(u8, "doc:\x00a"),
        .name = try alloc.dupe(u8, "body_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 7,
    };
    defer artifact_ref.deinit(alloc);

    const public_id = try artifactPublicIdAlloc(alloc, artifact_ref);
    defer alloc.free(public_id);

    var decoded = (try decodeArtifactPublicIdAlloc(alloc, public_id)).?;
    defer decoded.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded);

    const internal_key = try internalKeyForArtifactRefAlloc(alloc, decoded);
    defer alloc.free(internal_key);

    var decoded_internal = (try decodeArtifactRefAlloc(alloc, internal_key)).?;
    defer decoded_internal.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded_internal);
}

test "artifact public id round trips document unit chunk artifact refs" {
    const alloc = std.testing.allocator;

    var artifact_ref = types.ArtifactRef{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "document_chunks_v1"),
        .kind = .chunk,
        .chunk_id = 3,
        .unit_id = try alloc.dupe(u8, "page:000001"),
    };
    defer artifact_ref.deinit(alloc);

    const public_id = try artifactPublicIdAlloc(alloc, artifact_ref);
    defer alloc.free(public_id);

    var decoded = (try decodeArtifactPublicIdAlloc(alloc, public_id)).?;
    defer decoded.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded);

    const internal_key = try internalKeyForArtifactRefAlloc(alloc, decoded);
    defer alloc.free(internal_key);

    var decoded_internal = (try decodeArtifactRefAlloc(alloc, internal_key)).?;
    defer decoded_internal.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded_internal);
}

test "artifact public id round trips document unit asset artifact refs" {
    const alloc = std.testing.allocator;

    var artifact_ref = types.ArtifactRef{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "document_units_v1"),
        .kind = .asset,
        .unit_id = try alloc.dupe(u8, "page:000001"),
    };
    defer artifact_ref.deinit(alloc);

    const public_id = try artifactPublicIdAlloc(alloc, artifact_ref);
    defer alloc.free(public_id);

    var decoded = (try decodeArtifactPublicIdAlloc(alloc, public_id)).?;
    defer decoded.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded);

    const internal_key = try internalKeyForArtifactRefAlloc(alloc, decoded);
    defer alloc.free(internal_key);

    var decoded_internal = (try decodeArtifactRefAlloc(alloc, internal_key)).?;
    defer decoded_internal.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded_internal);
}

test "artifact public id round trips derived embedding refs" {
    const alloc = std.testing.allocator;

    var artifact_ref = types.ArtifactRef{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "chunk_dense_v1"),
        .kind = .embedding,
        .source = .{
            .kind = .chunk,
            .name = try alloc.dupe(u8, "body_chunks_v1"),
            .chunk_id = 2,
        },
    };
    defer artifact_ref.deinit(alloc);

    const public_id = try artifactPublicIdAlloc(alloc, artifact_ref);
    defer alloc.free(public_id);

    var decoded = (try decodeArtifactPublicIdAlloc(alloc, public_id)).?;
    defer decoded.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded);

    const internal_key = try internalKeyForArtifactRefAlloc(alloc, decoded);
    defer alloc.free(internal_key);

    var decoded_internal = (try decodeArtifactRefAlloc(alloc, internal_key)).?;
    defer decoded_internal.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded_internal);
}

test "artifact public id round trips document unit chunk derived embedding refs" {
    const alloc = std.testing.allocator;

    var artifact_ref = types.ArtifactRef{
        .document_id = try alloc.dupe(u8, "doc:a"),
        .name = try alloc.dupe(u8, "document_dense_v1"),
        .kind = .embedding,
        .source = .{
            .kind = .chunk,
            .name = try alloc.dupe(u8, "document_chunks_v1"),
            .chunk_id = 3,
            .unit_id = try alloc.dupe(u8, "page:000001"),
        },
    };
    defer artifact_ref.deinit(alloc);

    const public_id = try artifactPublicIdAlloc(alloc, artifact_ref);
    defer alloc.free(public_id);

    var decoded = (try decodeArtifactPublicIdAlloc(alloc, public_id)).?;
    defer decoded.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded);

    const internal_key = try internalKeyForArtifactRefAlloc(alloc, decoded);
    defer alloc.free(internal_key);

    var decoded_internal = (try decodeArtifactRefAlloc(alloc, internal_key)).?;
    defer decoded_internal.deinit(alloc);
    try expectArtifactRefEqual(artifact_ref, decoded_internal);
}

test "source semantic media input PDF page embedding member round trips through its public and stored keys" {
    const a = std.testing.allocator;
    const base = try internal_keys.documentUnitArtifactKeyAlloc(a, "source/a", "pages", "page:000001");
    defer a.free(base);
    const key = try internal_keys.derivedEmbeddingArtifactKeyAlloc(a, base, "visual");
    defer a.free(key);
    var public = try resolvePublicArtifactIdentityAlloc(a, key);
    defer public.deinit(a);
    var decoded = (try decodeArtifactPublicIdAlloc(a, public.id)).?;
    defer decoded.deinit(a);
    try std.testing.expectEqualStrings("source/a", decoded.document_id);
    try std.testing.expectEqualStrings("page:000001", decoded.source.?.unit_id.?);
    const restored = try internalKeyForArtifactRefAlloc(a, decoded);
    defer a.free(restored);
    try std.testing.expectEqualSlices(u8, key, restored);
}

test "decode embedding artifact identity for document embedding" {
    const alloc = std.testing.allocator;

    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc:a", "dv_v1");
    defer alloc.free(key);

    var identity = (try decodeEmbeddingArtifactIdentityAlloc(alloc, key)).?;
    defer identity.deinit(alloc);

    try std.testing.expectEqualStrings("dv_v1", identity.embedding_name);
    try std.testing.expectEqualStrings("doc:a", identity.doc_key);
    try std.testing.expect(identity.parent_doc_key == null);
    try std.testing.expect(identity.source_artifact_name == null);
    try std.testing.expect(identity.chunk_id == null);
}

test "decode embedding artifact identity for chunk embedding" {
    const alloc = std.testing.allocator;

    const chunk_key = try internal_keys.chunkArtifactKeyAlloc(alloc, "doc:a", "body_chunks_v1", 3);
    defer alloc.free(chunk_key);
    const key = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, chunk_key, "body_dense_v1");
    defer alloc.free(key);

    var identity = (try decodeEmbeddingArtifactIdentityAlloc(alloc, key)).?;
    defer identity.deinit(alloc);

    try std.testing.expectEqualStrings("body_dense_v1", identity.embedding_name);
    try std.testing.expectEqualStrings(chunk_key, identity.doc_key);
    try std.testing.expectEqualStrings("doc:a", identity.parent_doc_key.?);
    try std.testing.expectEqualStrings("body_chunks_v1", identity.source_artifact_name.?);
    try std.testing.expectEqual(@as(u32, 3), identity.chunk_id.?);
}

test "decode embedding artifact identity for document unit chunk embedding" {
    const alloc = std.testing.allocator;

    const chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc:a", "document_chunks_v1", "page:000001", 3);
    defer alloc.free(chunk_key);
    const key = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, chunk_key, "document_dense_v1");
    defer alloc.free(key);

    var identity = (try decodeEmbeddingArtifactIdentityAlloc(alloc, key)).?;
    defer identity.deinit(alloc);

    try std.testing.expectEqualStrings("document_dense_v1", identity.embedding_name);
    try std.testing.expectEqualStrings(chunk_key, identity.doc_key);
    try std.testing.expectEqualStrings("doc:a", identity.parent_doc_key.?);
    try std.testing.expectEqualStrings("document_chunks_v1", identity.source_artifact_name.?);
    try std.testing.expectEqual(@as(u32, 3), identity.chunk_id.?);
}

fn embeddingIdentityFailureSweep(alloc: Allocator, key: []const u8, transfer: bool) !void {
    var identity = (try decodeEmbeddingArtifactIdentityAlloc(alloc, key)).?;
    defer identity.deinit(alloc);
    if (transfer) {
        const doc_ptr = identity.doc_key.ptr;
        const parent = identity.parent_doc_key;
        const keys = identity.takeDocumentKeys();
        defer alloc.free(keys.doc_key);
        defer if (keys.parent_doc_key) |value| alloc.free(value);
        try std.testing.expectEqual(doc_ptr, keys.doc_key.ptr);
        if (parent) |value| try std.testing.expectEqual(value.ptr, keys.parent_doc_key.?.ptr);
        try std.testing.expectEqual(@as(usize, 0), identity.doc_key.len);
        try std.testing.expect(identity.parent_doc_key == null);
    }
}

test "embedding artifact identity cleanup and transfer survive every allocation failure" {
    const alloc = std.testing.allocator;
    const doc = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc\x00id", "dense\x00name");
    defer alloc.free(doc);
    const chunk = try internal_keys.chunkArtifactKeyAlloc(alloc, "doc\x00id", "chunks", 3);
    defer alloc.free(chunk);
    const unit_chunk = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, "doc\x00id", "chunks", "page\x00id", 3);
    defer alloc.free(unit_chunk);
    const derived_chunk = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, chunk, "dense");
    defer alloc.free(derived_chunk);
    const derived_unit = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, unit_chunk, "dense");
    defer alloc.free(derived_unit);
    const stored_doc = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc\x00id", "asset", "caption");
    defer alloc.free(stored_doc);
    const derived_doc = try internal_keys.derivedEmbeddingArtifactKeyAlloc(alloc, stored_doc, "dense");
    defer alloc.free(derived_doc);
    for ([_][]const u8{ doc, derived_chunk, derived_unit, derived_doc }) |key| {
        for ([_]bool{ false, true }) |transfer|
            try std.testing.checkAllAllocationFailures(alloc, embeddingIdentityFailureSweep, .{ key, transfer });
    }
}

test "model aware media vector windows retain parent ordinals and round trip public identities" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            const parent = try internal_keys.chunkArtifactKeyAlloc(a, "doc", "clips", 7);
            defer a.free(parent);
            for ([_]u32{ 0, 2 }) |index| {
                const child = try internal_keys.mediaWindowChildKeyAlloc(a, parent, index);
                defer a.free(child);
                try std.testing.expect(internal_keys.isChunkArtifactRecordKey(child));
                try std.testing.expectEqualStrings(parent, internal_keys.mediaWindowParent(child));
                const vector = try internal_keys.derivedEmbeddingArtifactKeyAlloc(a, child, "model");
                defer a.free(vector);
                try std.testing.expect(internal_keys.isDerivedEmbeddingArtifactKey(vector));
                try std.testing.expect(internal_keys.isRestoreArtifactKey(vector));
                var ref = (try decodeArtifactRefAlloc(a, vector)).?;
                defer ref.deinit(a);
                try std.testing.expectEqual(@as(?u32, 7), ref.source.?.chunk_id);
                try std.testing.expectEqual(@as(?u32, index), ref.source.?.window_index);
                const public = try artifactPublicIdAlloc(a, ref);
                defer a.free(public);
                var decoded = (try decodeArtifactPublicIdAlloc(a, public)).?;
                defer decoded.deinit(a);
                const restored = try internalKeyForArtifactRefAlloc(a, decoded);
                defer a.free(restored);
                try std.testing.expectEqualStrings(vector, restored);
                var identity = (try decodeEmbeddingArtifactIdentityAlloc(a, vector)).?;
                defer identity.deinit(a);
                try std.testing.expectEqualStrings(child, identity.doc_key);
            }
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}
