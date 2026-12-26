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

//! Wire vocabulary of the context-dependency host call (see
//! context_host_json.zig). Dependency-free so API-layer hosts can answer
//! without linking storage internals.

const std = @import("std");
const Allocator = std.mem.Allocator;
const resolution = @import("enrichment/context_resolution.zig");

pub const Op = enum(u32) {
    /// Request: command JSON. Response: empty once applied on this replica.
    propose = 1,
    /// Response: "1" when this replica leads the group.
    is_leader = 2,
    /// Request: `{"dependent","notice"}`.
    deliver = 3,
    /// Request: `{"table","key"}`. Response: `{"value":string|null}`.
    lookup = 4,
    /// Request: `{"table","envelope","offset","limit"}`. Response: page.
    query = 5,
    /// Request: `{"table","request","k"}`. Response: page.
    request = 6,
    /// Response: `{"table_id","inbound":[DeclaredConfig]}`.
    topology = 7,
    /// Request: `{"table","graph_index","node","edge_types","direction","limit","include_generated"}`.
    /// Response: `[{"edge_type","neighbor","outgoing"}]`.
    edges = 8,
    /// Request: `{"table","key","names"}`. Response: `{"<artifact>":value|null}`.
    artifacts = 9,
    /// Request: `{"table","envelope","after","limit"}`: the page after key
    /// `after` (exclusive; "" from the start). Response: page.
    scan = 10,
    /// Response: the host's opaque owner authority for this plan.
    begin_work = 11,
    /// Request: an owner authority and the command planned under it.
    propose_work = 12,
    /// Request: `{"table","key","names"}`. Response: CapturedArtifactInputs.
    artifact_inputs = 13,
    /// Response: "1" when the publication owner has activated audience capture.
    artifact_inputs_ready = 14,
    /// Response: "1" when the publication owner can commit source-row evidence.
    row_evidence_ready = 15,
    /// Request: `{"table","key","names"}`. Returns values and optional exact inherited rows.
    artifact_input_row_evidence = 16,
    /// Response: "1" when the publication owner can commit inherited rows.
    inherited_rows_ready = 17,
};

/// A group-local context read (lookup mode `context_read`), routed by key
/// to the group owning it.
///
/// `dependencies`: the dependency report of artifact `names[0]` on document
/// `key`, plus whether this group's inbox still holds unapplied notices.
/// `outbox_pending`: whether this group's outbox (or an unreconciled
/// generated record) still holds a change for `dependent_table_id`.
/// `impact`: this group's reverse lineage rows for input `key` of
/// `input_table_id`, reported under `own_table_id`.
/// `artifact_publication_audience`: the union of recorded source table
/// identities for `names` in a single read transaction. The all-producer
/// variant also covers retired producers and requires empty names.
/// `artifact_inputs`: the requested values and their inherited source
/// audience from one owner snapshot.
/// `artifact_input_row_evidence`: the same snapshot with exact consumed rows
/// when the owner can prove the whole inherited row scope.
/// `artifact_dependency_evidence`: service-only report with retained row-image evidence.
/// `artifact_impact_evidence`: service-only reverse lineage with the exact retained manifest for each edge.
pub const ReadRequest = struct {
    op: enum { edges, artifacts, dependencies, artifact_dependency_evidence, outbox_pending, impact, artifact_impact_evidence, artifact_projection_evidence, artifact_publication_audience, all_artifact_publication_audiences, artifact_inputs, artifact_input_row_evidence },
    key: []const u8,
    graph_index: []const u8 = "",
    edge_types: []const []const u8 = &.{},
    direction: @import("enrichment/context_sources.zig").GraphSpec.Direction = .out,
    limit: u32 = 0,
    include_generated: bool = false,
    names: []const []const u8 = &.{},
    fields: []const []const u8 = &.{},
    include_all_fields: bool = true,
    artifact_view: enum { descriptive, seed } = .descriptive,
    dependent_table_id: []const u8 = "",
    input_table_id: []const u8 = "",
    own_table_id: []const u8 = "",
    revision: []const u8 = "",
    transitive: bool = false,
    max_depth: u32 = 8,
};

pub const ImpactWitness = struct {
    key: []const u8,
    artifact: []const u8,
    manifest: std.json.Value,
};

pub fn checkedImpactWitness(reference: ?usize, key: []const u8, row_version: ?u64, path: []const []const u8, witnesses: []const ImpactWitness) !usize {
    if (path.len == 0) return error.InvalidDependencyState;
    const position = reference orelse return error.InvalidDependencyState;
    if (position >= witnesses.len) return error.InvalidDependencyState;
    const witness = witnesses[position];
    if (!std.mem.eql(u8, witness.key, key) or !std.mem.eql(u8, witness.artifact, path[0])) return error.InvalidDependencyState;
    if (witness.manifest != .object) return error.InvalidDependencyState;
    const version = witness.manifest.object.get("version") orelse return error.InvalidDependencyState;
    if (version != .integer or version.integer <= 0) return error.InvalidDependencyState;
    if (path.len == 1 and (row_version orelse return error.InvalidDependencyState) != version.integer) return error.InvalidDependencyState;
    return position;
}

pub const CapturedArtifactInputs = struct {
    values_json: []const u8,
    inherited_source_table_ids: []const []const u8,
    complete: bool,

    pub fn resolved(self: CapturedArtifactInputs) resolution.CapturedArtifactInputs {
        return .{
            .values_json = self.values_json,
            .inherited_source_table_ids = self.inherited_source_table_ids,
            .complete = self.complete,
        };
    }
};
pub const CapturedArtifactRowEvidence = struct {
    capture: CapturedArtifactInputs,
    /// Null if any input in the batch requires table-wide scope.
    rows: ?[]const Row,

    pub const Row = @import("enrichment/context_dependency_store.zig").BoundSourceRow.Wire;
};

pub const ArtifactProjectionEvidence = union(enum) {
    ordinary: [32]u8,
    unavailable,
    bound: struct {
        projection_digest: [32]u8,
        manifest: []const u8,
    },
};

pub const max_artifact_projection_evidence = 64;
pub const max_artifact_publication_audience_names = 64;

pub fn artifactProjectionDigest(alloc: Allocator, value: std.json.Value) ![32]u8 {
    const encoded = try std.json.Stringify.valueAlloc(alloc, value, .{});
    defer alloc.free(encoded);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(encoded, &digest, .{});
    return digest;
}

/// Unlike the older context controls, this read returns publication evidence
/// for a projected payload and is available only to authenticated services.
pub fn isPrivateArtifactEvidenceRead(alloc: Allocator, raw: []const u8) !bool {
    if (raw.len == 0) return false;
    const Header = struct {
        mode: ?[]const u8 = null,
        context: ?struct { op: ?[]const u8 = null } = null,
    };
    var header = std.json.parseFromSlice(Header, alloc, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer header.deinit();
    const mode = header.value.mode orelse return false;
    if (std.mem.eql(u8, mode, @import("artifact_publication_transport.zig").UploadLookup.mode)) return true;
    const context = header.value.context orelse return false;
    const op = context.op orelse return false;
    return std.mem.eql(u8, mode, "context_read") and
        (std.mem.eql(u8, op, "artifact_projection_evidence") or std.mem.eql(u8, op, "artifact_publication_audience") or std.mem.eql(u8, op, "all_artifact_publication_audiences") or
            std.mem.eql(u8, op, "artifact_inputs") or std.mem.eql(u8, op, "artifact_dependency_evidence") or
            std.mem.eql(u8, op, "artifact_impact_evidence") or std.mem.eql(u8, op, "artifact_input_row_evidence"));
}

/// Page response: `{"rows":[{"key","value"}],"exhausted":bool}`.
pub const WirePage = struct {
    rows: []const struct { key: []const u8, value: []const u8, primary_image: bool = false } = &.{},
    exhausted: bool = true,
    ranked_primary_table_id: ?u64 = null,
    ranked_producer_audience: ?resolution.RankedProducerAudience = null,
};

/// Encode a resolution page for the wire (hosts answering query/request).
pub fn encodePageAlloc(alloc: Allocator, rows: []const resolution.Row, exhausted: bool) ![]u8 {
    return encodeRankedPageAlloc(alloc, rows, exhausted, null, null);
}

/// Only the routed query host can attest to a fenced ranking index.
/// A complete table audience never implies complete ranked row evidence.
pub fn encodeRankedPageAlloc(alloc: Allocator, rows: []const resolution.Row, exhausted: bool, primary_table_id: ?u64, producer: ?resolution.RankedProducerAudience) ![]u8 {
    if (primary_table_id != null and producer != null) return error.InvalidDependencyState;
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.appendSlice(alloc, "{\"rows\":[");
    for (rows, 0..) |row, i| {
        if (i != 0) try out.append(alloc, ',');
        try out.print(alloc, "{{\"key\":{f},\"value\":{f}", .{ std.json.fmt(row.key, .{}), std.json.fmt(row.value, .{}) });
        if (row.primary_image) try out.appendSlice(alloc, ",\"primary_image\":true");
        try out.append(alloc, '}');
    }
    try out.print(alloc, "],\"exhausted\":{}", .{exhausted});
    if (producer) |proof| try out.print(alloc, ",\"ranked_producer_audience\":{f}", .{std.json.fmt(proof, .{})});
    if (primary_table_id) |id| try out.print(alloc, ",\"ranked_primary_table_id\":{d}", .{id});
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

test "context page carries exact primary image provenance and defaults legacy rows to false" {
    const a = std.testing.allocator;
    const primary = "{\"b\":1e2, \"a\":false}";
    const encoded = try encodePageAlloc(a, &.{
        .{ .key = @constCast("primary"), .value = @constCast(primary), .primary_image = true },
        .{ .key = @constCast("projected"), .value = @constCast("{\"a\":false}") },
    }, true);
    defer a.free(encoded);
    const parsed = try std.json.parseFromSlice(WirePage, a, encoded, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings(primary, parsed.value.rows[0].value);
    try std.testing.expect(parsed.value.rows[0].primary_image);
    try std.testing.expect(!parsed.value.rows[1].primary_image);
}

test "reverse lineage rejects a witness for another document or version" {
    const a = std.testing.allocator;
    var manifest = try std.json.parseFromSlice(std.json.Value, a, "{\"version\":2}", .{});
    defer manifest.deinit();
    const path: []const []const u8 = &.{"brief"};
    const witnesses = [_]ImpactWitness{.{ .key = "dependent", .artifact = "brief", .manifest = manifest.value }};
    try std.testing.expectEqual(@as(usize, 0), try checkedImpactWitness(0, "dependent", 2, path, &witnesses));
    try std.testing.expectError(error.InvalidDependencyState, checkedImpactWitness(0, "other", 2, path, &witnesses));
    try std.testing.expectError(error.InvalidDependencyState, checkedImpactWitness(0, "dependent", 1, path, &witnesses));
    try std.testing.expectError(error.InvalidDependencyState, checkedImpactWitness(null, "dependent", 2, path, &witnesses));
    try std.testing.expectError(error.InvalidDependencyState, checkedImpactWitness(1, "dependent", 2, path, &witnesses));
    try std.testing.expectError(error.InvalidDependencyState, checkedImpactWitness(0, "dependent", 2, &.{"other"}, &witnesses));
    const request =
        \\{"mode":"context_read","context":{"op":"artifact_impact_evidence"}}
    ;
    try std.testing.expect(try isPrivateArtifactEvidenceRead(a, request));
}

test "captured inherited row evidence requires service authentication" {
    const a = std.testing.allocator;
    const request =
        \\{"mode":"context_read","context":{"op":"artifact_input_row_evidence","key":"row","names":["summary"]}}
    ;
    try std.testing.expect(try isPrivateArtifactEvidenceRead(a, request));
    const parsed = try std.json.parseFromSlice(struct { mode: []const u8, context: ReadRequest }, a, request, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(.artifact_input_row_evidence, parsed.value.context.op);
    const wire = CapturedArtifactRowEvidence.Row.fromBound(.{ .table_id = "srv:1", .key = "row", .row_digest = @splat(0xaa) });
    const payload = try std.json.Stringify.valueAlloc(a, wire, .{});
    defer a.free(payload);
    const roundtrip = try std.json.parseFromSlice(CapturedArtifactRowEvidence.Row, a, payload, .{});
    defer roundtrip.deinit();
    try std.testing.expectEqualStrings("sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &roundtrip.value.row_digest);
}
