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
const record_reader = @import("antfly-json").records;
const ant_json = @import("antfly-json");
const span_writer = @import("db/query/json_span_writer.zig");

pub const unit_names = [_][]const u8{ "unit_id", "_parent_unit_key", "_source_artifact_name", "_source_field", "provenance" };
pub const unit_keys = [_][]const u8{ "id", "key", "artifact_name", "source_field", "provenance" };

/// Preserve the unit envelope before projecting or discarding a member body.
/// Only producer metadata crosses this boundary, never the unselected fields
/// of the member or a similarly named primary row.
pub fn unitMetadataAlloc(alloc: std.mem.Allocator, raw: []const u8) ![]const u8 {
    var fields: [unit_names.len - 1]?[]const u8 = undefined;
    const work = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    ant_json.objectFields(work, raw, unit_names[1..], &fields) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return "",
    };
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(alloc);
    inline for (unit_keys[1..], 0..) |name, i| {
        if (fields[i]) |value| {
            try out.append(alloc, if (out.items.len == 0) '{' else ',');
            try out.appendSlice(alloc, "\"" ++ name ++ "\":");
            try out.appendSlice(alloc, value);
        }
    }
    if (out.items.len == 0) return "";
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub const position_version = "hn3";
const legacy_position_version = "hn2";
const unit_commitment_domain = "antfly-hierarchy-unit-commitment-v1";
/// Private storage metadata used to prove that a payload belongs to the
/// selected hierarchy revision. Public serializers and synthetic projections
/// must remove it even when a caller explicitly requests the field.
pub const unit_fingerprint_field = "_artifact_unit_fingerprint";
/// A local repair can promote page windows before it commits the manifest.
/// The stamp proves that a retried window belongs to the same transition.
pub const repair_transition_field = "_artifact_repair_transition";
const unit_storage_fields = [_][]const u8{ unit_fingerprint_field, repair_transition_field };
/// Private coordinator/shard transport field. It is never persisted and is
/// removed before a grouped-unit response crosses the public API boundary.
pub const grouped_unit_revision_envelope_field = "_hierarchy_unit_revision_token";
pub const block_size: u32 = 128;

/// Built-in graph view of the containment edge (`docs/design/query-api.md`
/// "Hierarchy" / "Graph view"): a synthetic index name, reachable from
/// `graph`/`graph_queries` like any other, with one edge type whose
/// properties are `position` and `revision`. There is no catalog entry for
/// it; `db.zig` recognizes the name before the ordinary `graphIndex` lookup.
pub const builtin_graph_index_name = "_hierarchy";
pub const contains_edge_type = "_contains";

pub fn artifactDigestAlloc(alloc: std.mem.Allocator, units: anytype) ![]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-hierarchy-artifact-v1");
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, @intCast(units.len), .big);
    hasher.update(&encoded);
    for (units) |unit| {
        std.mem.writeInt(u64, &encoded, @intCast(unit.key.len), .big);
        hasher.update(&encoded);
        hasher.update(unit.key);
        std.mem.writeInt(u64, &encoded, @intCast(unit.fingerprint.len), .big);
        hasher.update(&encoded);
        hasher.update(unit.fingerprint);
    }
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    hasher.final(&digest);
    return try lowerHexAlloc(alloc, &digest);
}

pub fn blockCount(unit_count: u32) u32 {
    if (unit_count == 0) return 0;
    return std.math.divCeil(u32, unit_count, block_size) catch unreachable;
}

pub fn summaryValueAlloc(
    alloc: std.mem.Allocator,
    generation: u64,
    digest: []const u8,
    unit_count: u32,
    block_count: u32,
) ![]u8 {
    return summaryWithTextReplayAlloc(alloc, generation, digest, unit_count, block_count, null);
}

/// Local proof that the same atomic commit queued the selected head for
/// text replay. Older or reconstructed summaries require a full projection.
pub fn summaryWithTextReplayAlloc(
    alloc: std.mem.Allocator,
    generation: u64,
    digest: []const u8,
    unit_count: u32,
    block_count: u32,
    text_head: ?[]const u8,
) ![]u8 {
    if (generation == 0 or !digestIsValid(digest) or block_count != blockCount(unit_count)) {
        return error.InvalidDocumentExtractionState;
    }
    return try std.json.Stringify.valueAlloc(alloc, .{
        .kind = "document_unit_navigation_summary_v1",
        .generation = generation,
        .digest = digest,
        .unit_count = unit_count,
        .block_count = block_count,
        .block_size = block_size,
        .text_head = text_head,
    }, .{ .emit_null_optional_fields = false });
}

pub fn blockValueAlloc(
    alloc: std.mem.Allocator,
    block_index: u32,
    units: anytype,
) ![]u8 {
    return try std.json.Stringify.valueAlloc(alloc, .{
        .kind = "document_unit_navigation_block_v1",
        .block_index = block_index,
        .units = units,
    }, .{});
}

pub fn indexMetadataMatches(
    alloc: std.mem.Allocator,
    state_raw: []const u8,
    summary_raw: []const u8,
    expected_generation: u64,
) !bool {
    const Header = struct {
        navigation_digest: std.json.Value = .null,
        navigation_block_count: std.json.Value = .null,
        navigation_block_size: std.json.Value = .null,
    };
    const state = record_reader.parseFromSlice(Header, alloc, state_raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer state.deinit();
    return try matchingBlockCount(alloc, state.value, summary_raw, expected_generation) != null;
}

/// A caller that already decoded the header can check the summary and
/// locate the first obsolete block without parsing the child inventory.
pub fn matchingBlockCount(alloc: std.mem.Allocator, header: anytype, summary: []const u8, generation: u64) !?u32 {
    if (generation == 0 or header.navigation_digest != .string or header.navigation_block_count != .integer or
        header.navigation_block_size != .integer or header.navigation_block_size.integer != block_size) return null;
    const blocks = std.math.cast(u32, header.navigation_block_count.integer) orelse return null;
    if (!try summaryMatches(alloc, summary, generation, header.navigation_digest.string, blocks, null)) return null;
    return blocks;
}

/// Receipt recovery can also check the exact unit count from the manifest.
/// Block counts alone cannot distinguish different lengths in the last block.
pub fn summaryMatches(
    alloc: std.mem.Allocator,
    summary_raw: []const u8,
    expected_generation: u64,
    expected_digest: []const u8,
    expected_blocks: u32,
    expected_units: ?u32,
) !bool {
    if (!digestIsValid(expected_digest)) return false;
    var summary = std.json.parseFromSlice(std.json.Value, alloc, summary_raw, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer summary.deinit();
    if (summary.value != .object) return false;
    const kind = summary.value.object.get("kind") orelse return false;
    const generation = summary.value.object.get("generation") orelse return false;
    const digest = summary.value.object.get("digest") orelse return false;
    const unit_count = summary.value.object.get("unit_count") orelse return false;
    const blocks = summary.value.object.get("block_count") orelse return false;
    const summary_block_size = summary.value.object.get("block_size") orelse return false;
    if (kind != .string or !std.mem.eql(u8, kind.string, "document_unit_navigation_summary_v1") or
        generation != .integer or generation.integer <= 0 or
        digest != .string or unit_count != .integer or blocks != .integer or summary_block_size != .integer)
    {
        return false;
    }
    const count = std.math.cast(u32, unit_count.integer) orelse return false;
    const block_count = std.math.cast(u32, blocks.integer) orelse return false;
    const summary_generation = std.math.cast(u64, generation.integer) orelse return false;
    return summary_generation == expected_generation and
        std.mem.eql(u8, expected_digest, digest.string) and
        expected_blocks == block_count and (expected_units == null or expected_units.? == count) and
        summary_block_size.integer == block_size and
        block_count == blockCount(count);
}

fn digestIsValid(digest: []const u8) bool {
    if (digest.len != std.crypto.hash.sha2.Sha256.digest_length * 2) return false;
    for (digest) |byte| {
        if (!((byte >= '0' and byte <= '9') or (byte >= 'a' and byte <= 'f'))) return false;
    }
    return true;
}

/// Removes storage-only hierarchy metadata from an owned JSON value before it
/// crosses a public response boundary. Keeping this operation next to the
/// field definition makes it difficult for new response shapes to accidentally
/// expose the artifact-revision fingerprint.
pub fn stripUnitFingerprintValue(alloc: std.mem.Allocator, value: *std.json.Value) void {
    if (value.* != .object) return;
    for (unit_storage_fields) |field| removeOwnedObjectField(alloc, &value.object, field);
}

/// Removes every hierarchy field reserved for storage or internal transport
/// before a value crosses the public API boundary. Internal shard encoders
/// must opt into their stricter revision-envelope serializer instead.
pub const hierarchy_internal_fields = unit_storage_fields ++ [_][]const u8{grouped_unit_revision_envelope_field};
pub const public_internal_fields = hierarchy_internal_fields ++ [_][]const u8{"_resolution_work"};
pub fn stripPublicInternalFieldsValue(alloc: std.mem.Allocator, value: *std.json.Value) void {
    if (value.* != .object) return;
    for (public_internal_fields) |field| removeOwnedObjectField(alloc, &value.object, field);
}

fn removeOwnedObjectField(
    alloc: std.mem.Allocator,
    object: *std.json.ObjectMap,
    field: []const u8,
) void {
    if (object.fetchOrderedRemove(field)) |removed| {
        alloc.free(@constCast(removed.key));
        var removed_value = removed.value;
        deinitJsonValue(alloc, &removed_value);
    }
}

pub const Position = struct {
    source_revision: []const u8,
    artifact_name_hex: []const u8,
    generation: u64,
    ordinal: u64,
    /// Domain-separated commitment to the private storage fingerprint. The
    /// fingerprint itself must never be recoverable from a public cursor.
    unit_commitment: []const u8,
};

pub fn positionAlloc(
    alloc: std.mem.Allocator,
    source_revision: []const u8,
    artifact_name: []const u8,
    generation: u64,
    ordinal: usize,
    unit_fingerprint: []const u8,
) ![]u8 {
    if (!isLowerHex(source_revision) or source_revision.len != std.crypto.hash.sha2.Sha256.digest_length * 2 or
        artifact_name.len == 0 or unit_fingerprint.len == 0)
    {
        return error.InvalidHierarchyNavigationPosition;
    }
    const artifact_name_hex = try lowerHexAlloc(alloc, artifact_name);
    defer alloc.free(artifact_name_hex);
    const unit_commitment = try unitCommitmentAlloc(
        alloc,
        source_revision,
        artifact_name,
        generation,
        @intCast(ordinal),
        unit_fingerprint,
    );
    defer alloc.free(unit_commitment);
    return try std.fmt.allocPrint(
        alloc,
        "{s}/{s}/{s}/{d:0>20}/{d:0>20}/{s}",
        .{ position_version, source_revision, artifact_name_hex, generation, ordinal, unit_commitment },
    );
}

pub fn parsePosition(position: []const u8) !Position {
    var parts = std.mem.splitScalar(u8, position, '/');
    const version = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    if (std.mem.eql(u8, version, legacy_position_version)) {
        return error.HierarchyNavigationPositionVersionStale;
    }
    const source_revision = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    const artifact_name_hex = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    const generation_text = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    const ordinal_text = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    const unit_commitment = parts.next() orelse return error.InvalidHierarchyNavigationPosition;
    if (parts.next() != null or !std.mem.eql(u8, version, position_version) or
        source_revision.len != std.crypto.hash.sha2.Sha256.digest_length * 2 or !isLowerHex(source_revision) or
        artifact_name_hex.len == 0 or artifact_name_hex.len % 2 != 0 or !isLowerHex(artifact_name_hex) or
        generation_text.len != 20 or ordinal_text.len != 20 or
        unit_commitment.len != std.crypto.hash.sha2.Sha256.digest_length * 2 or !isLowerHex(unit_commitment))
    {
        return error.InvalidHierarchyNavigationPosition;
    }
    return .{
        .source_revision = source_revision,
        .artifact_name_hex = artifact_name_hex,
        .generation = std.fmt.parseUnsigned(u64, generation_text, 10) catch return error.InvalidHierarchyNavigationPosition,
        .ordinal = std.fmt.parseUnsigned(u64, ordinal_text, 10) catch return error.InvalidHierarchyNavigationPosition,
        .unit_commitment = unit_commitment,
    };
}

pub fn parsePositionForArtifact(artifact_name: []const u8, position: []const u8) !Position {
    const parsed = try parsePosition(position);
    if (!encodedComponentMatches(parsed.artifact_name_hex, artifact_name)) {
        return error.InvalidHierarchyNavigationPosition;
    }
    return parsed;
}

/// Verifies a private storage fingerprint against the non-reversible
/// commitment carried by a public cursor. Binding every hierarchy coordinate
/// prevents commitments from being correlated across revisions or positions.
pub fn positionUnitFingerprintMatches(
    position: Position,
    artifact_name: []const u8,
    unit_fingerprint: []const u8,
) bool {
    if (!encodedComponentMatches(position.artifact_name_hex, artifact_name)) return false;
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    unitCommitment(
        &digest,
        position.source_revision,
        artifact_name,
        position.generation,
        position.ordinal,
        unit_fingerprint,
    );
    return encodedComponentMatches(position.unit_commitment, &digest);
}

fn unitCommitmentAlloc(
    alloc: std.mem.Allocator,
    source_revision: []const u8,
    artifact_name: []const u8,
    generation: u64,
    ordinal: u64,
    unit_fingerprint: []const u8,
) ![]u8 {
    var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    unitCommitment(&digest, source_revision, artifact_name, generation, ordinal, unit_fingerprint);
    return try lowerHexAlloc(alloc, &digest);
}

fn unitCommitment(
    out: *[std.crypto.hash.sha2.Sha256.digest_length]u8,
    source_revision: []const u8,
    artifact_name: []const u8,
    generation: u64,
    ordinal: u64,
    unit_fingerprint: []const u8,
) void {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update(unit_commitment_domain);
    hashLengthPrefixed(&hasher, source_revision);
    hashLengthPrefixed(&hasher, artifact_name);
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, generation, .big);
    hasher.update(&encoded);
    std.mem.writeInt(u64, &encoded, ordinal, .big);
    hasher.update(&encoded);
    hashLengthPrefixed(&hasher, unit_fingerprint);
    hasher.final(out);
}

fn hashLengthPrefixed(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u64, &encoded, @intCast(value.len), .big);
    hasher.update(&encoded);
    hasher.update(value);
}

/// Returns true when `encoded` is the canonical lowercase-hex representation
/// of `raw` without allocating or decoding attacker-controlled cursor bytes.
pub fn encodedComponentMatches(encoded: []const u8, raw: []const u8) bool {
    if (encoded.len % 2 != 0 or encoded.len / 2 != raw.len or !isLowerHex(encoded)) return false;
    for (raw, 0..) |byte, i| {
        if (encoded[i * 2] != hexDigit(byte >> 4) or encoded[i * 2 + 1] != hexDigit(byte & 0x0f)) return false;
    }
    return true;
}

/// The public encoder applies the final field mask. A storage projection
/// that selects or removes an array index compacts that array, so a second
/// pass could silently return a different element. In that case fetch just
/// the requested roots, preserving the explicit producer for special fields.
pub const DeferredFields = struct {
    fields: []const []const u8,
    include_all: bool,
    roots: std.StringArrayHashMapUnmanaged(void) = .empty,

    pub fn init(a: std.mem.Allocator, fields: []const []const u8, include_all: bool, deferred: bool) !@This() {
        var selected = @This(){ .fields = fields, .include_all = include_all };
        if (include_all or !deferred) return selected;
        for (fields) |field| {
            var parts = std.mem.tokenizeScalar(u8, field, '.');
            _ = parts.next(); // the top-level document is an object
            while (parts.next()) |part| {
                if (std.mem.indexOfNone(u8, part, "0123456789") == null) break;
            } else continue;
            break;
        } else return selected;

        errdefer selected.deinit(a);
        for (fields) |field| {
            if (std.mem.startsWith(u8, field, "-")) {
                if (std.mem.indexOfScalar(u8, field, '.') == null) try selected.roots.put(a, field, {});
                continue;
            }
            var parts = std.mem.tokenizeScalar(u8, field, '.');
            const first = parts.next() orelse continue;
            if (std.mem.eql(u8, first, "_chunks") or std.mem.eql(u8, first, "_embeddings") or std.mem.eql(u8, first, "_artifacts")) _ = parts.next();
            try selected.roots.put(a, field[0..parts.index], {});
        }
        selected.fields = selected.roots.keys();
        selected.include_all = selected.fields.len == 0;
        return selected;
    }

    pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
        self.roots.deinit(a);
    }
};

test "deferred fields preserve array positions and keep named producers" {
    const a = std.testing.allocator;
    const fields = [_][]const u8{ "tags.1.name", "tags.2", "-tags.0", "title", "_chunks.parts.2.text", "_embeddings.named", "-large" };
    var picks = try DeferredFields.init(a, &fields, false, true);
    defer picks.deinit(a);
    try std.testing.expect(!picks.include_all);
    const expected = [_][]const u8{ "tags", "title", "_chunks.parts", "_embeddings.named", "-large" };
    try std.testing.expectEqual(expected.len, picks.fields.len);
    for (expected, picks.fields) |want, got| try std.testing.expectEqualStrings(want, got);

    var full = try DeferredFields.init(a, &.{"-tags.0"}, false, true);
    defer full.deinit(a);
    try std.testing.expect(full.include_all and full.fields.len == 0);
    var immediate = try DeferredFields.init(a, &fields, false, false);
    defer immediate.deinit(a);
    try std.testing.expect(immediate.fields.ptr == fields[0..].ptr);
}

pub fn stripUnitFingerprintAlloc(alloc: std.mem.Allocator, stored: []const u8) ![]u8 {
    return stripUnitFingerprintWithOptions(alloc, stored, .{});
}

pub fn stripUnitFingerprintWithOptions(alloc: std.mem.Allocator, stored: []const u8, options: std.json.ParseOptions) ![]u8 {
    // Non-default duplicate handling or per-token limits require the
    // general parser. Only the final bytes belong to the result arena.
    if (options.duplicate_field_behavior != .@"error" or options.max_value_len != null) {
        const work = @import("antfly_platform").allocator.reclaimingScratch(alloc);
        var parsed = try std.json.parseFromSlice(std.json.Value, work, stored, options);
        defer parsed.deinit();
        if (parsed.value != .object) return error.InvalidDocumentExtractionState;
        for (unit_storage_fields) |field| _ = parsed.value.object.orderedRemove(field);
        return try std.json.Stringify.valueAlloc(alloc, parsed.value, .{});
    }
    const result = span_writer.omitRootFieldsAlloc(alloc, stored, &unit_storage_fields, options.parse_numbers, .always) catch |err| switch (err) {
        error.InvalidProjectedDocumentJson => return error.InvalidDocumentExtractionState,
        else => return err,
    };
    return result.?;
}

/// Produces the public representation of an artifact payload while preserving
/// byte-for-byte compatibility for payloads that do not contain private
/// hierarchy metadata. Artifact lookup is also valid for opaque, non-JSON
/// values, so only parse object-shaped payloads that may require sanitization.
/// The allocation-free lexical probe recognizes both literal and JSON-escaped
/// reserved keys, so ordinary payloads avoid semantic parsing even when their
/// user data contains escapes. Malformed opaque payloads retain their byte
/// representation unless a key-shaped token decodes to a private marker, which
/// fails closed.
pub fn publicArtifactPayloadAlloc(alloc: std.mem.Allocator, stored: []const u8) ![]u8 {
    return (try sanitizedArtifactPayloadAlloc(alloc, stored)) orelse try alloc.dupe(u8, stored);
}

/// Returns owned replacement bytes only when sanitization changed the
/// payload. A null result allows a short-lived reader to borrow the input.
pub fn sanitizedArtifactPayloadAlloc(alloc: std.mem.Allocator, stored: []const u8) !?[]u8 {
    if (!objectContainsPrivateFieldToken(stored)) return null;

    return span_writer.omitRootFieldsAlloc(alloc, stored, &public_internal_fields, true, .if_changed) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidDocumentExtractionState,
    };
}

/// Detects reserved key-shaped tokens in object-shaped payloads without first
/// parsing them. Because the payload may be malformed, nesting and comma state
/// are untrustworthy, so every quote is treated as an independent
/// resynchronization point. Each probe decodes at most one reserved-field name
/// and must be followed by a closing quote, optional whitespace, and `:`. The
/// resulting scan is allocation-free and O(payload length) with a small fixed
/// constant.
fn objectContainsPrivateFieldToken(stored: []const u8) bool {
    var index: usize = 0;
    while (index < stored.len and std.ascii.isWhitespace(stored[index])) : (index += 1) {}
    if (index == stored.len or stored[index] != '{') return false;
    index += 1;

    while (std.mem.indexOfScalarPos(u8, stored, index, '"')) |quote| {
        index = quote + 1;
        // Every reserved name starts with an underscore, literal or
        // Unicode-escaped. Keep probing at every quote in malformed text.
        if (index == stored.len) break;
        if (stored[index] != '_' and stored[index] != '\\') continue;
        const closing = for (public_internal_fields) |field| {
            if (jsonQuotedAsciiEnd(stored, index, field)) |end| break end;
        } else null;
        if (closing) |closing_quote| {
            var after = closing_quote + 1;
            while (after < stored.len and std.ascii.isWhitespace(stored[after])) : (after += 1) {}
            if (after < stored.len and stored[after] == ':') return true;
        }
    }
    return false;
}

/// Matches one quoted JSON string against an ASCII field name, decoding in
/// place and returning the closing quote. It never scans beyond the expected
/// decoded length, which bounds recovery work even for attacker-controlled
/// unterminated strings. Reserved hierarchy fields are ASCII, so non-ASCII
/// code points and surrogate pairs cannot match.
fn jsonQuotedAsciiEnd(stored: []const u8, content_start: usize, expected: []const u8) ?usize {
    var stored_index = content_start;
    for (expected) |expected_byte| {
        if (stored_index == stored.len) return null;
        const decoded: u8 = if (stored[stored_index] == '\\') blk: {
            stored_index += 1;
            if (stored_index == stored.len) return null;
            const escaped = stored[stored_index];
            stored_index += 1;
            break :blk switch (escaped) {
                '"', '\\', '/' => escaped,
                'b' => 0x08,
                'f' => 0x0c,
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'u' => unicode: {
                    if (stored.len - stored_index < 4) return null;
                    var code_point: u16 = 0;
                    for (stored[stored_index .. stored_index + 4]) |hex| {
                        code_point = code_point * 16 + (jsonHexNibble(hex) orelse return null);
                    }
                    stored_index += 4;
                    if (code_point > std.math.maxInt(u8)) return null;
                    break :unicode @intCast(code_point);
                },
                else => return null,
            };
        } else blk: {
            const plain = stored[stored_index];
            stored_index += 1;
            if (plain < 0x20 or plain == '"') return null;
            break :blk plain;
        };
        if (decoded != expected_byte) return null;
    }
    if (stored_index == stored.len or stored[stored_index] != '"') return null;
    return stored_index;
}

fn jsonHexNibble(byte: u8) ?u8 {
    return switch (byte) {
        '0'...'9' => byte - '0',
        'a'...'f' => byte - 'a' + 10,
        'A'...'F' => byte - 'A' + 10,
        else => null,
    };
}

fn lowerHexAlloc(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    const encoded_len = std.math.mul(usize, raw.len, 2) catch return error.OutOfMemory;
    const out = try alloc.alloc(u8, encoded_len);
    for (raw, 0..) |byte, i| {
        out[i * 2] = hexDigit(byte >> 4);
        out[i * 2 + 1] = hexDigit(byte & 0x0f);
    }
    return out;
}

fn hexDigit(value: u8) u8 {
    return if (value < 10) '0' + value else 'a' + (value - 10);
}

fn isLowerHex(value: []const u8) bool {
    if (value.len == 0) return false;
    for (value) |byte| {
        if (!((byte >= '0' and byte <= '9') or (byte >= 'a' and byte <= 'f'))) return false;
    }
    return true;
}

fn deinitJsonValue(alloc: std.mem.Allocator, value: *std.json.Value) void {
    switch (value.*) {
        .string => |text| alloc.free(text),
        .number_string => |text| alloc.free(text),
        .array => |*array| {
            for (array.items) |*item| deinitJsonValue(alloc, item);
            array.deinit();
        },
        .object => |*object| {
            var iterator = object.iterator();
            while (iterator.next()) |entry| {
                alloc.free(@constCast(entry.key_ptr.*));
                deinitJsonValue(alloc, entry.value_ptr);
            }
            object.deinit(alloc);
        },
        else => {},
    }
}

test "hierarchy positions round trip arbitrary components and preserve artifact ordering" {
    const alloc = std.testing.allocator;
    const revision = "0000000000000000000000000000000000000000000000000000000000000000";
    const left = try positionAlloc(alloc, revision, "asset/alpha", 7, 3, "finger/print");
    defer alloc.free(left);
    const right = try positionAlloc(alloc, revision, "asset0alpha", 7, 3, "finger/print");
    defer alloc.free(right);
    try std.testing.expect(std.mem.lessThan(u8, left, right));
    const parsed = try parsePositionForArtifact("asset/alpha", left);
    try std.testing.expectEqual(@as(u64, 7), parsed.generation);
    try std.testing.expectEqual(@as(u64, 3), parsed.ordinal);
    try std.testing.expect(positionUnitFingerprintMatches(parsed, "asset/alpha", "finger/print"));
    try std.testing.expect(!encodedComponentMatches(parsed.unit_commitment, "finger/print"));
    try std.testing.expect(std.mem.indexOf(u8, left, "66696e6765722f7072696e74") == null);
    try std.testing.expectError(error.InvalidHierarchyNavigationPosition, parsePositionForArtifact("asset", left));
    try std.testing.expectError(
        error.HierarchyNavigationPositionVersionStale,
        parsePosition("hn2/legacy"),
    );
}

test "hierarchy payloads retain only encoded fields across a page of coordinate arrays" {
    const a = std.testing.allocator;
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(a);
    try raw.appendSlice(a, "{\"_artifact_unit_fingerprint\":\"marker\",\"provenance\":{\"boxes\":[");
    for (0..255) |_| try raw.appendSlice(a, "[2,1,2,1],");
    try raw.appendSlice(a, "[0]]}}");
    const visible = raw.items[std.mem.indexOf(u8, raw.items, "\"provenance\"").?..];
    for ([_]bool{ false, true }) |artifact| {
        var page = std.heap.ArenaAllocator.init(a);
        defer page.deinit();
        var outputs: [32][]const u8 = undefined;
        for (&outputs) |*out| out.* = if (artifact)
            try publicArtifactPayloadAlloc(page.allocator(), raw.items)
        else
            try stripUnitFingerprintAlloc(page.allocator(), raw.items);
        // No borrowed input, parsed objects or growing writer buffers may
        // remain in the request arena. Allow for arena growth and alignment.
        for (outputs) |out| {
            try std.testing.expectEqual(@as(u8, '{'), out[0]);
            try std.testing.expectEqualStrings(visible, out[1..]);
        }
        try std.testing.expect(page.queryCapacity() < 4 * outputs.len * visible.len);
    }
}

fn hierarchyPayloadReplayCase(a: std.mem.Allocator) !void {
    // Cross the writer's sizing buffer, including escapes on both sides
    // of a long string, and leave keys to validate after the omitted value.
    const body: [8192]u8 = @splat('x');
    const raw = "{\"t\":\"\\u0061" ++ body ++ "\\n\",\"_artifact_unit_fingerprint\":{\"k\":1},\"\\u0062\":false}";
    const expected = "{\"t\":\"a" ++ body ++ "\\n\",\"b\":false}";
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    try std.testing.expectEqualStrings(expected, try stripUnitFingerprintAlloc(arena.allocator(), raw));
    try std.testing.expectEqualStrings(expected, try publicArtifactPayloadAlloc(arena.allocator(), raw));
}

test "hierarchy payloads replay large escaped strings into the result owner" {
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, hierarchyPayloadReplayCase, .{});
}

fn hierarchyProjectionAllocationCase(a: std.mem.Allocator) !void {
    const raw =
        \\{ "_artifact_unit_finger\u0070rint": {"x":[1,false]}, "ke\u0079": [1.00,1e+0,true,null,{"_artifact_unit_fingerprint":"keep","x":"\uD83D\uDE00"}] }
    ;
    const projected = try stripUnitFingerprintAlloc(a, raw);
    defer a.free(projected);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    defer parsed.deinit();
    _ = parsed.value.object.orderedRemove(unit_fingerprint_field);
    const expected = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(expected);
    try std.testing.expectEqualStrings(expected, projected);
    const artifact = try publicArtifactPayloadAlloc(a, raw);
    defer a.free(artifact);
    try std.testing.expectEqualStrings(expected, artifact);
}

test "hierarchy payload streaming checks skipped fields and unwinds allocation failures" {
    const a = std.testing.allocator;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, hierarchyProjectionAllocationCase, .{});
    for ([_][]const u8{
        "{\"_artifact_unit_fingerprint\":1,\"_artifact_unit_finger\\u0070rint\":2}",
        "{\"_artifact_unit_fingerprint\":{\"x\":1,\"\\u0078\":2}}",
        "{\"_artifact_unit_fingerprint\":1,\"a\":[{\"x\":1,\"\\u0078\":2}]}",
    }) |raw| {
        try std.testing.expectError(error.DuplicateField, stripUnitFingerprintAlloc(a, raw));
        try std.testing.expectError(error.InvalidDocumentExtractionState, publicArtifactPayloadAlloc(a, raw));
    }
    try std.testing.expectError(error.InvalidDocumentExtractionState, stripUnitFingerprintAlloc(a, "[]"));
    try std.testing.expectError(error.InvalidDocumentExtractionState, publicArtifactPayloadAlloc(a, "{\"_artifact_unit_fingerprint\":1}[]"));
}

test "hierarchy payload streaming retains SQL precision and custom parser policies" {
    const a = std.testing.allocator;
    const raw = "{\"_artifact_unit_fingerprint\":1,\"n\":[1.0000000000000001,-0.00,1e-400,1e400]}";
    const precise = try stripUnitFingerprintWithOptions(a, raw, .{ .parse_numbers = false });
    defer a.free(precise);
    try std.testing.expectEqualStrings("{\"n\":[1.0000000000000001,-0.00,1e-400,1e400]}", precise);
    const last = try stripUnitFingerprintWithOptions(a, "{\"x\":0,\"x\":1}", .{ .duplicate_field_behavior = .use_last });
    defer a.free(last);
    try std.testing.expectEqualStrings("{\"x\":1}", last);
    try std.testing.expectError(error.ValueTooLong, stripUnitFingerprintWithOptions(a, raw, .{ .max_value_len = 2 }));
}

test "hierarchy stored-value sanitizer always removes the unit fingerprint" {
    const alloc = std.testing.allocator;
    const sanitized = try stripUnitFingerprintAlloc(
        alloc,
        "{\"text\":\"alpha\",\"_artifact_unit_fingerprint\":\"secret\",\"_artifact_repair_transition\":\"private\"}",
    );
    defer alloc.free(sanitized);
    try ant_json.testing.expectEqualJsonText(alloc, "{\"text\":\"alpha\"}", sanitized);

    var value = try std.json.parseFromSliceLeaky(
        std.json.Value,
        alloc,
        "{\"text\":\"alpha\",\"_artifact_unit_fingerprint\":\"secret\",\"_hierarchy_unit_revision_token\":\"private\"}",
        .{ .allocate = .alloc_always },
    );
    defer deinitJsonValue(alloc, &value);
    stripPublicInternalFieldsValue(alloc, &value);
    try std.testing.expect(value.object.get(unit_fingerprint_field) == null);
    try std.testing.expect(value.object.get(grouped_unit_revision_envelope_field) == null);
    try std.testing.expectEqualStrings("alpha", value.object.get("text").?.string);
}

test "public artifact payload sanitizer preserves opaque values and strips every private hierarchy field" {
    const alloc = std.testing.allocator;

    const opaque_payload = "opaque-artifact-bytes _artifact_unit_fingerprint";
    const unchanged = try publicArtifactPayloadAlloc(alloc, opaque_payload);
    defer alloc.free(unchanged);
    try std.testing.expectEqualStrings(opaque_payload, unchanged);

    const ordinary_json = "{ \"text\": \"_artifact_unit_fingerprint\" }";
    var refused = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expect((try sanitizedArtifactPayloadAlloc(refused.allocator(), ordinary_json)) == null);
    try std.testing.expectError(error.OutOfMemory, sanitizedArtifactPayloadAlloc(refused.allocator(), "{\"_artifact_unit_fingerprint\":\"internal\"}"));
    const unchanged_json = try publicArtifactPayloadAlloc(alloc, ordinary_json);
    defer alloc.free(unchanged_json);
    try std.testing.expectEqualStrings(ordinary_json, unchanged_json);

    const escaped_value_json = "{ \"text\": \"_artifact_unit_finger\\u0070rint\" }";
    const unchanged_escaped_value = try publicArtifactPayloadAlloc(alloc, escaped_value_json);
    defer alloc.free(unchanged_escaped_value);
    try std.testing.expectEqualStrings(escaped_value_json, unchanged_escaped_value);

    const nested_private_name = "{ \"metadata\": { \"_artifact_unit_fingerprint\": \"user-data\" } }";
    const unchanged_nested_private_name = try publicArtifactPayloadAlloc(alloc, nested_private_name);
    defer alloc.free(unchanged_nested_private_name);
    try std.testing.expectEqualStrings(nested_private_name, unchanged_nested_private_name);

    const sanitized = try publicArtifactPayloadAlloc(
        alloc,
        "{\"text\":\"alpha\",\"_artifact_unit_fingerprint\":\"secret\",\"_hierarchy_unit_revision_token\":\"private\"}",
    );
    defer alloc.free(sanitized);
    try ant_json.testing.expectEqualJsonText(alloc, "{\"text\":\"alpha\"}", sanitized);

    const escaped_private_fields = try publicArtifactPayloadAlloc(
        alloc,
        "{\"text\":\"alpha\",\"_artifact_unit_finger\\u0070rint\":\"secret\",\"_hierarchy_unit_revision_toke\\u006e\":\"private\"}",
    );
    defer alloc.free(escaped_private_fields);
    try ant_json.testing.expectEqualJsonText(alloc, "{\"text\":\"alpha\"}", escaped_private_fields);

    const stamp = try publicArtifactPayloadAlloc(alloc,
        \\{"_artifact_repair_transiti\u006fn":"private","metadata":{"_artifact_repair_transition":"kept"}}
    );
    defer alloc.free(stamp);
    try ant_json.testing.expectEqualJsonText(alloc,
        \\{"metadata":{"_artifact_repair_transition":"kept"}}
    , stamp);

    const malformed_opaque = "{opaque\\artifact";
    const unchanged_malformed_opaque = try publicArtifactPayloadAlloc(alloc, malformed_opaque);
    defer alloc.free(unchanged_malformed_opaque);
    try std.testing.expectEqualStrings(malformed_opaque, unchanged_malformed_opaque);

    const malformed_escaped_value = "{\"text\":\"_artifact_unit_finger\\u0070rint\"";
    const unchanged_malformed_escaped_value = try publicArtifactPayloadAlloc(alloc, malformed_escaped_value);
    defer alloc.free(unchanged_malformed_escaped_value);
    try std.testing.expectEqualStrings(malformed_escaped_value, unchanged_malformed_escaped_value);

    const malformed_literal_value = "{\"text\":\"_artifact_unit_fingerprint\"";
    const unchanged_malformed_literal_value = try publicArtifactPayloadAlloc(alloc, malformed_literal_value);
    defer alloc.free(unchanged_malformed_literal_value);
    try std.testing.expectEqualStrings(malformed_literal_value, unchanged_malformed_literal_value);

    try std.testing.expectError(
        error.InvalidDocumentExtractionState,
        publicArtifactPayloadAlloc(alloc, "{\"_artifact_unit_fingerprint\":"),
    );
    try std.testing.expectError(
        error.InvalidDocumentExtractionState,
        publicArtifactPayloadAlloc(alloc, "{\"text\":\"alpha\",\"_artifact_unit_finger\\u0070rint\" : \"secret\""),
    );
    try std.testing.expectError(
        error.InvalidDocumentExtractionState,
        publicArtifactPayloadAlloc(alloc, "{\"_hierarchy_unit_revision_toke\\u006e\":\"private\","),
    );
    try std.testing.expectError(
        error.InvalidDocumentExtractionState,
        publicArtifactPayloadAlloc(alloc, "{\"text\":\"alpha\" \"_artifact_unit_finger\\u0070rint\":\"secret\"}"),
    );
    try std.testing.expectError(
        error.InvalidDocumentExtractionState,
        publicArtifactPayloadAlloc(alloc, "{\"text\":\"unterminated, \"_hierarchy_unit_revision_toke\\u006e\":\"private\"}"),
    );
}
