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

//! Context-dependency host operations as one JSON call.
//!
//! A distributed host (the data server) serves a group's DB with five
//! capabilities: propose a replicated command to the group, report whether
//! this replica leads it, deliver a change notice to every group of a
//! dependent table, read other tables (and other shards of this table), and
//! report the table's identity and inbound dependents. Expressing them as one
//! `(op, request JSON) -> response JSON` call keeps the storage-owner ABI to a
//! single function pointer and lets direct (non-ABI) hosts use the same
//! adapter.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const context_dependency_db = @import("context_dependency_db.zig");
const reader_mod = @import("context_source_db_reader.zig");
const resolution = @import("enrichment/context_resolution.zig");
const command_mod = @import("enrichment/context_dependency_command.zig");

const wire = @import("context_host_wire.zig");
pub const Op = wire.Op;
pub const WirePage = wire.WirePage;
pub const encodePageAlloc = wire.encodePageAlloc;
pub const encodeStatementPageAlloc = wire.encodeStatementPageAlloc;

pub const Call = struct {
    ptr: *anyopaque,
    /// Response bytes are owned by `alloc`.
    call_fn: *const fn (ptr: *anyopaque, alloc: Allocator, op: Op, request: []const u8) anyerror![]u8,

    fn call(self: Call, alloc: Allocator, op: Op, request: []const u8) ![]u8 {
        return self.call_fn(self.ptr, alloc, op, request);
    }
};

/// Adapter state; must outlive every DB it is installed on.
pub const Host = struct {
    call: Call,

    pub fn replication(self: *Host) context_dependency_db.Replication {
        return .{ .ptr = self, .propose_fn = propose, .is_owner_fn = isLeader, .begin_work_fn = beginWork, .propose_work_fn = proposeWork };
    }

    pub fn dispatcher(self: *Host) context_dependency_db.Dispatcher {
        return .{ .ptr = self, .deliver = deliver };
    }

    pub fn readSource(self: *Host) reader_mod.ReadSource {
        return .{
            .ptr = self,
            .lookup_fn = lookup,
            .query_fn = query,
            .request_fn = request,
            .scan_fn = scan,
            .edges_fn = edges,
            .artifacts_fn = artifacts,
            .artifact_inputs_fn = artifactInputs,
            .artifact_inputs_ready_fn = artifactInputsReady,
            .row_evidence_ready_fn = rowEvidenceReady,
            .artifact_input_row_evidence_fn = artifactInputRowEvidence,
            .inherited_rows_ready_fn = inheritedRowsReady,
            .statement_audience_ready_fn = statementAudienceReady,
        };
    }

    fn artifactInputsReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        return capabilityReady(ptr, alloc, .artifact_inputs_ready);
    }

    fn rowEvidenceReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        return capabilityReady(ptr, alloc, .row_evidence_ready);
    }

    fn inheritedRowsReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        return capabilityReady(ptr, alloc, .inherited_rows_ready);
    }

    fn statementAudienceReady(ptr: *anyopaque, alloc: Allocator) anyerror!bool {
        return capabilityReady(ptr, alloc, .statement_audience_ready);
    }

    fn capabilityReady(ptr: *anyopaque, alloc: Allocator, op: Op) anyerror!bool {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const out = try self.call.call(alloc, op, "");
        defer alloc.free(out);
        if (std.mem.eql(u8, out, "1")) return true;
        if (std.mem.eql(u8, out, "0")) return false;
        return error.InvalidDependencyState;
    }

    pub fn topology(self: *Host) Topology {
        return .{ .ptr = self, .fetch_fn = fetchTopology };
    }

    fn propose(ptr: *anyopaque, alloc: Allocator, command: command_mod.Command) anyerror!void {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, command, .{});
        defer alloc.free(encoded);
        alloc.free(try self.call.call(alloc, .propose, encoded));
    }

    fn beginWork(ptr: *anyopaque, alloc: Allocator) ![]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        return self.call.call(alloc, .begin_work, "");
    }

    fn proposeWork(ptr: *anyopaque, alloc: Allocator, scope: []const u8, command: command_mod.Command) !void {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .scope = scope, .command = command }, .{});
        defer alloc.free(encoded);
        alloc.free(try self.call.call(alloc, .propose_work, encoded));
    }

    fn isLeader(ptr: *anyopaque) bool {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const out = self.call.call(std.heap.page_allocator, .is_leader, "") catch return false;
        defer std.heap.page_allocator.free(out);
        return std.mem.eql(u8, out, "1");
    }

    fn deliver(ptr: *anyopaque, alloc: Allocator, dependent: []const u8, notice: []const u8) anyerror!void {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .dependent = dependent, .notice = notice }, .{});
        defer alloc.free(encoded);
        alloc.free(try self.call.call(alloc, .deliver, encoded));
    }

    fn lookup(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8) anyerror!?[]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .key = key }, .{});
        defer alloc.free(encoded);
        const out = try self.call.call(alloc, .lookup, encoded);
        defer alloc.free(out);
        const parsed = try record_reader.parseFromSlice(struct { value: ?[]const u8 = null }, alloc, out, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        return if (parsed.value.value) |v| try alloc.dupe(u8, v) else null;
    }

    fn query(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, offset: u32, limit: u32) anyerror!resolution.Page {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .envelope = envelope, .offset = offset, .limit = limit }, .{});
        defer alloc.free(encoded);
        return pageFrom(alloc, try self.call.call(alloc, .query, encoded), null);
    }

    fn request(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, request_json: []const u8, k: u32) anyerror!resolution.Page {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const evidence = try @import("enrichment/context_sources.zig").requiresStatementEvidence(alloc, request_json, null);
        const encoded = if (evidence)
            try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .request = request_json, .k = k, .statement_evidence = true }, .{})
        else
            try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .request = request_json, .k = k }, .{});
        defer alloc.free(encoded);
        return pageFrom(alloc, try self.call.call(alloc, .request, encoded), .{ .table_id = table_id, .request_json = request_json, .k = k, .evidence = evidence });
    }

    fn scan(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, envelope: []const u8, after: []const u8, limit: u32) anyerror!resolution.Page {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .envelope = envelope, .after = after, .limit = limit }, .{});
        defer alloc.free(encoded);
        return pageFrom(alloc, try self.call.call(alloc, .scan, encoded), null);
    }

    fn edges(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, graph_index: []const u8, node: []const u8, types: []const []const u8, direction: @import("enrichment/context_sources.zig").GraphSpec.Direction, options: resolution.EdgeOptions) anyerror![]resolution.Edge {
        const self: *Host = @ptrCast(@alignCast(ptr));
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .graph_index = graph_index, .node = node, .edge_types = types, .direction = direction, .limit = options.limit, .include_generated = options.include_generated }, .{});
        defer alloc.free(encoded);
        const out = try self.call.call(alloc, .edges, encoded);
        defer alloc.free(out);
        const parsed = try record_reader.parseFromSlice([]const struct { edge_type: []const u8, neighbor: []const u8, outgoing: bool }, alloc, out, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const list = try alloc.alloc(resolution.Edge, parsed.value.len);
        var filled: usize = 0;
        errdefer {
            for (list[0..filled]) |edge| {
                alloc.free(edge.edge_type);
                alloc.free(edge.neighbor);
            }
            alloc.free(list);
        }
        for (parsed.value, list) |src, *dst| {
            const t = try alloc.dupe(u8, src.edge_type);
            errdefer alloc.free(t);
            dst.* = .{ .edge_type = t, .neighbor = try alloc.dupe(u8, src.neighbor), .outgoing = src.outgoing };
            filled += 1;
        }
        return list;
    }

    fn artifacts(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        return self.readArtifacts(alloc, .artifacts, table_id, key, names);
    }

    fn artifactInputs(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        return self.readArtifacts(alloc, .artifact_inputs, table_id, key, names);
    }

    fn artifactInputRowEvidence(ptr: *anyopaque, alloc: Allocator, table_id: []const u8, key: []const u8, names: []const []const u8) anyerror![]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        return self.readArtifacts(alloc, .artifact_input_row_evidence, table_id, key, names);
    }

    fn readArtifacts(self: *Host, alloc: Allocator, op: Op, table_id: []const u8, key: []const u8, names: []const []const u8) ![]u8 {
        const encoded = try std.json.Stringify.valueAlloc(alloc, .{ .table = table_id, .key = key, .names = names }, .{});
        defer alloc.free(encoded);
        return self.call.call(alloc, op, encoded);
    }

    fn fetchTopology(ptr: *anyopaque, alloc: Allocator) anyerror![]u8 {
        const self: *Host = @ptrCast(@alignCast(ptr));
        return self.call.call(alloc, .topology, "");
    }
};

/// Source of this table's identity and inbound dependents (JSON
/// `{"table_id","inbound":[...]}`), fetched by the group leader and
/// replicated so every replica stages notices from the same topology.
pub const Topology = struct {
    ptr: *anyopaque,
    fetch_fn: *const fn (ptr: *anyopaque, alloc: Allocator) anyerror![]u8,

    pub fn fetch(self: Topology, alloc: Allocator) ![]u8 {
        return self.fetch_fn(self.ptr, alloc);
    }
};

const PageRequest = struct { table_id: []const u8, request_json: []const u8, k: u32, evidence: bool };

fn pageFrom(alloc: Allocator, owned: []u8, expected: ?PageRequest) !resolution.Page {
    defer alloc.free(owned);
    const parsed = try record_reader.parseFromSlice(WirePage, alloc, owned, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const statement_evidence = if (expected) |spec| blk: {
        const statement = try wire.checkStatementPage(alloc, spec.table_id, spec.request_json, spec.k, parsed.value);
        if (spec.evidence and !statement) return error.InvalidDependencyState;
        break :blk spec.evidence;
    } else false;
    if (expected == null and parsed.value.statement_audience != null) return error.InvalidDependencyState;
    const audience = if (parsed.value.statement_audience) |id| try alloc.dupe(u8, id) else null;
    errdefer if (audience) |id| alloc.free(id);
    const rows = try alloc.alloc(resolution.Row, parsed.value.rows.len);
    var filled: usize = 0;
    errdefer {
        for (rows[0..filled]) |row| {
            alloc.free(row.key);
            alloc.free(row.value);
            if (row.statement_artifact_inputs_json) |capture| alloc.free(capture);
        }
        alloc.free(rows);
    }
    var evidence_bytes: usize = 0;
    for (parsed.value.rows, rows) |src, *dst| {
        try wire.checkStatementRow(src, statement_evidence, &evidence_bytes);
        const key = try alloc.dupe(u8, src.key);
        errdefer alloc.free(key);
        const value = try alloc.dupe(u8, src.value);
        errdefer alloc.free(value);
        dst.* = .{
            .key = key,
            .value = value,
            .primary_image = src.primary_image,
            .statement_artifact_inputs_json = if (src.statement_artifact_inputs_json) |capture| try alloc.dupe(u8, capture) else null,
        };
        filled += 1;
    }
    return .{
        .rows = rows,
        .exhausted = parsed.value.exhausted,
        .statement_audience = audience,
        .ranked_primary_table_id = parsed.value.ranked_primary_table_id,
        .ranked_producer_audience = if (parsed.value.ranked_producer_audience) |proof| .{
            .corpus = proof.corpus,
            .sources = try alloc.dupe(u64, proof.sources),
        } else null,
    };
}

test "statement audience qualifies primary SQL and Cypher output even for empty membership" {
    const a = std.testing.allocator;
    const ctx = @import("enrichment/context_sources.zig");
    const dependencies = @import("enrichment/context_dependency_store.zig");
    const Statement = dependencies.StatementAudience;
    const Fixture = struct {
        id: ?[]const u8 = null,
        empty: bool = false,
        active: bool = true,

        fn call(ptr: *anyopaque, alloc: Allocator, op: Op, req: []const u8) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            switch (op) {
                .artifact_inputs_ready, .row_evidence_ready, .inherited_rows_ready => return alloc.dupe(u8, "1"),
                .statement_audience_ready => return alloc.dupe(u8, if (self.active) "1" else "0"),
                .request => {
                    try std.testing.expect(std.mem.indexOf(u8, req, "\"table\":\"srv:71\"") != null);
                    const rows: []const resolution.Row = if (self.empty) &.{} else &.{.{
                        .key = @constCast("member"),
                        .value = @constCast("{\"title\":\"primary\"}"),
                        .primary_image = true,
                    }};
                    if (self.id) |id| return encodeStatementPageAlloc(alloc, rows, true, id);
                    return encodePageAlloc(alloc, rows, true);
                },
                else => return error.UnexpectedContextRead,
            }
        }
    };
    var fixture: Fixture = .{};
    var host: Host = .{ .call = .{ .ptr = &fixture, .call_fn = Fixture.call } };
    var remote: reader_mod.RemoteReader = .{ .source = host.readSource(), .own_table_id = "srv:61" };
    const reader = remote.reader();
    const cases = [_]struct { json: []const u8, audience: Statement }{
        .{
            .json =
            \\{"s":{"query":{"table":"hydration","sql":{"statement":"SELECT _id FROM membership"},"limit":2},"fields":["title"]}}
            ,
            .audience = .{ .source_id = 71, .sql_table_id = 83 },
        },
        .{
            .json =
            \\{"s":{"query":{"table":"hydration","cypher":{"graph":"refs","query":"MATCH (n) RETURN n"},"limit":2},"fields":["title"]}}
            ,
            .audience = .{ .source_id = 71, .graph = .{ .graph_id = 50, .graph_revision = 2, .name = "refs", .sources = &.{ 71, 83 }, .binding_digest = @splat(3) } },
        },
    };
    for (cases) |case| {
        var config = try ctx.parsePublicJson(a, case.json, "");
        defer config.deinit();
        @constCast(&config.sources[0]).table_id = "srv:71";
        var bindings = try ctx.bindAlloc(a, &config, .{ .object = .empty });
        defer bindings.deinit();
        const id = try case.audience.encode(a);
        defer a.free(id);
        fixture = .{ .id = id, .active = false };
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, resolution.resolveAlloc(a, reader, &bindings, .{}));
        fixture.empty = true;
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, resolution.resolveAlloc(a, reader, &bindings, .{}));
        fixture = .{ .id = id };
        var result = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer result.deinit(a);
        try std.testing.expect(result.statement_coverage);
        try std.testing.expect(result.inherited_audience_complete and result.inherited_rows.len == 0);
        try std.testing.expect(result.inputs.len == 1 and result.inputs[0].row_digest == null);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:71", id }), result.inherited_source_table_ids);

        fixture.empty = true;
        var empty = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer empty.deinit(a);
        try std.testing.expect(empty.inherited_audience_complete and empty.inputs.len == 0 and empty.inherited_rows.len == 0);
        try std.testing.expectEqualDeep(result.inherited_source_table_ids, empty.inherited_source_table_ids);
        const unknown = try (Statement{ .source_id = 71 }).encode(a);
        defer a.free(unknown);
        fixture.id = unknown;
        var unqualified = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer unqualified.deinit(a);
        try std.testing.expectEqualStrings(unknown, unqualified.inherited_source_table_ids[1]);
        try std.testing.expect(!std.meta.eql(empty.rendered.fingerprint, unqualified.rendered.fingerprint));

        fixture.id = null;
        var legacy = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer legacy.deinit(a);
        try std.testing.expect(!legacy.inherited_audience_complete and legacy.inherited_rows.len == 0);
        try std.testing.expectEqualStrings(dependencies.incomplete_inherited_audience, legacy.inherited_source_table_ids[0]);
    }
}

test "statement audience rejects wrong hydration table, request kind, graph and ranked pages" {
    const a = std.testing.allocator;
    const Statement = @import("enrichment/context_dependency_store.zig").StatementAudience;
    const sql = try (Statement{ .source_id = 71, .sql_table_id = 83 }).encode(a);
    defer a.free(sql);
    const graph = try (Statement{ .source_id = 71, .graph = .{ .graph_id = 3, .graph_revision = 4, .name = "people", .binding_digest = @splat(1), .sources = &.{71} } }).encode(a);
    defer a.free(graph);
    const sql_request: PageRequest = .{ .table_id = "srv:71", .request_json = "{\"sql\":{\"statement\":\"SELECT _id FROM docs\"}}", .k = 1, .evidence = false };
    const cypher_request: PageRequest = .{ .table_id = "srv:71", .request_json = "{\"cypher\":{\"graph\":\"refs\",\"query\":\"MATCH (n) RETURN n\"}}", .k = 1, .evidence = false };
    const ranked: PageRequest = .{ .table_id = "srv:71", .request_json = "{\"semantic_search\":\"ranked\"}", .k = 1, .evidence = false };
    var wrong_table = sql_request;
    wrong_table.table_id = "srv:83";
    for ([_]?PageRequest{ wrong_table, cypher_request, ranked, null }) |bad|
        try std.testing.expectError(error.InvalidDependencyState, pageFrom(a, try encodeStatementPageAlloc(a, &.{}, true, sql), bad));
    for ([_]PageRequest{ sql_request, cypher_request }) |bad|
        try std.testing.expectError(error.InvalidDependencyState, pageFrom(a, try encodeStatementPageAlloc(a, &.{}, true, graph), bad));
    for ([_]WirePage{
        .{ .statement_audience = sql, .ranked_primary_table_id = 71 },
        .{ .statement_audience = sql, .ranked_producer_audience = .{ .corpus = 71, .sources = &.{71} } },
        .{ .statement_audience = sql, .exhausted = false },
        .{ .statement_audience = "statement:v1:bad" },
        .{ .statement_audience = sql, .rows = &.{.{ .key = "projected", .value = "{}" }} },
    }) |bad| try std.testing.expectError(error.InvalidDependencyState, pageFrom(a, try std.json.Stringify.valueAlloc(a, bad, .{}), sql_request));
    try std.testing.expectError(error.InvalidDependencyState, encodeStatementPageAlloc(a, &.{}, false, sql));
}

test "statement artifact inputs follow SQL and Cypher members without a second artifact lookup" {
    const a = std.testing.allocator;
    const ctx = @import("enrichment/context_sources.zig");
    const dependencies = @import("enrichment/context_dependency_store.zig");
    const Fixture = struct {
        sidecar: ?[]const u8,
        audience: ?[]const u8 = null,
        supported: bool = true,
        expects_evidence: bool = true,
        reads: usize = 0,

        fn call(ptr: *anyopaque, alloc: Allocator, op: Op, req: []const u8) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            switch (op) {
                .artifact_inputs_ready => return alloc.dupe(u8, if (self.supported) "1" else "0"),
                .row_evidence_ready, .inherited_rows_ready, .statement_audience_ready => return alloc.dupe(u8, "1"),
                .request => {
                    self.reads += 1;
                    if (self.expects_evidence) {
                        try std.testing.expect(std.mem.indexOf(u8, req, "\"statement_evidence\":true") != null);
                    } else try std.testing.expect(std.mem.indexOf(u8, req, "\"statement_evidence\"") == null);
                    const rows = [_]resolution.Row{.{
                        .key = @constCast("member"),
                        .value = @constCast("{\"title\":\"primary\"}"),
                        .primary_image = true,
                        .statement_artifact_inputs_json = self.sidecar,
                    }};
                    if (self.audience) |id| return encodeStatementPageAlloc(alloc, &rows, true, id);
                    return encodePageAlloc(alloc, &rows, true);
                },
                else => return error.UnexpectedContextRead,
            }
        }
    };
    const capture: wire.CapturedArtifactRowEvidence = .{
        .capture = .{
            .values_json = "{\"summary\":{\"label\":\"approved\"}}",
            .inherited_source_table_ids = &.{"srv:83"},
            .complete = true,
        },
        .rows = &.{wire.CapturedArtifactRowEvidence.Row.fromBound(.{ .table_id = "srv:83", .key = "source", .row_digest = @splat(0x42) })},
    };
    const original: wire.StatementArtifactInputs = .{ .capture = capture, .manifests = &.{"{\"version\":1}"} };
    const approved = try std.json.Stringify.valueAlloc(a, try original.approved(capture.capture.values_json), .{});
    defer a.free(approved);
    const replacement: wire.StatementArtifactInputs = .{ .capture = capture, .manifests = &.{"{\"version\":2}"} };
    const changed = try std.json.Stringify.valueAlloc(a, try replacement.approved(capture.capture.values_json), .{});
    defer a.free(changed);
    const wrong_name = try std.json.Stringify.valueAlloc(a, try original.approved("{\"other\":\"unapproved\"}"), .{});
    defer a.free(wrong_name);
    var fixture: Fixture = .{ .sidecar = approved };
    var host: Host = .{ .call = .{ .ptr = &fixture, .call_fn = Fixture.call } };
    var remote: reader_mod.RemoteReader = .{ .source = host.readSource(), .own_table_id = "srv:71" };
    const reader = remote.reader();
    const grant =
        \\"_antfly_execution_grant_v1":{"principal":"basic:one","signature":"test","artifact_source":"srv:71","artifact_names":["summary"],"artifact_fields":["_artifacts.summary.label","title"]}
    ;
    const tail =
        \\},"limit":1},"fields":["title","_artifacts.summary.label"]}}
    ;
    for ([_][]const u8{
        "{\"s\":{\"query\":{\"sql\":{\"statement\":\"SELECT _id FROM docs\"," ++ grant ++ tail,
        "{\"s\":{\"query\":{\"cypher\":{\"graph\":\"refs\",\"query\":\"MATCH (n) RETURN n\"," ++ grant ++ tail,
    }) |json| {
        var config = try ctx.parsePublicJson(a, json, "");
        defer config.deinit();
        var bindings = try ctx.bindAlloc(a, &config, .{ .object = .empty });
        defer bindings.deinit();
        fixture.sidecar = approved;
        var result = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer result.deinit(a);
        try std.testing.expect(std.mem.indexOf(u8, result.rendered.json, "approved") != null);
        try std.testing.expectEqualStrings("srv:83", result.inherited_source_table_ids[0]);
        // Exact artifact rows cannot prove the membership of an arbitrary
        // statement. Retain the conservative marker with the producer IDs.
        try std.testing.expect(!result.inherited_audience_complete);
        try std.testing.expectEqualStrings(dependencies.incomplete_inherited_audience, result.inherited_source_table_ids[1]);
        try std.testing.expectEqual(dependencies.sourceRowDigest("{\"title\":\"primary\"}"), result.inputs[0].row_digest.?);
        const issued = try (dependencies.StatementAudience{ .source_id = 71 }).encode(a);
        defer a.free(issued);
        fixture.audience = issued;
        var with_corpus = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer with_corpus.deinit(a);
        try std.testing.expect(!with_corpus.inherited_audience_complete and with_corpus.inherited_rows.len == 0);
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "srv:71", "srv:83", issued, dependencies.incomplete_inherited_audience }), with_corpus.inherited_source_table_ids);
        try std.testing.expectEqualStrings(result.rendered.json, with_corpus.rendered.json);
        try std.testing.expectEqual(result.inputs[0].row_digest, with_corpus.inputs[0].row_digest);
        fixture.audience = null;
        fixture.sidecar = changed;
        var next = try resolution.resolveAlloc(a, reader, &bindings, .{});
        defer next.deinit(a);
        try std.testing.expectEqualStrings(result.rendered.json, next.rendered.json);
        try std.testing.expect(!std.mem.eql(u8, &result.rendered.fingerprint, &next.rendered.fingerprint));
        fixture.sidecar = null;
        try std.testing.expectError(error.StoredDestinationAuthorizationInvalid, resolution.resolveAlloc(a, reader, &bindings, .{}));
        fixture.sidecar = wrong_name;
        try std.testing.expectError(error.InvalidDependencyState, resolution.resolveAlloc(a, reader, &bindings, .{}));
        fixture.supported = false;
        try std.testing.expectError(error.ContextArtifactsUnavailable, resolution.resolveAlloc(a, reader, &bindings, .{}));
        fixture.supported = true;
    }
    try std.testing.expectEqual(@as(usize, 10), fixture.reads);
    fixture.expects_evidence = false;
    fixture.sidecar = null;
    const primary =
        \\{"sql":{"statement":"SELECT _id FROM docs","_antfly_execution_grant_v1":{"principal":"basic:one","signature":"test"}},"limit":1}
    ;
    var page = try reader.request_fn.?(reader.ptr, a, "", primary, 1);
    defer page.deinit(a);
    try std.testing.expect(page.rows[0].statement_artifact_inputs_json == null);
    fixture.sidecar = approved;
    try std.testing.expectError(error.StoredDestinationAuthorizationInvalid, reader.request_fn.?(reader.ptr, a, "", primary, 1));
}

test "statement artifact inputs page owns all evidence across allocation failures" {
    const Fixture = struct {
        fn run(a: Allocator) !void {
            const row: resolution.Row = .{
                .key = @constCast("member"),
                .value = @constCast("{}"),
                .primary_image = true,
                .statement_artifact_inputs_json = "{\"approved\":\"captured\"}",
            };
            const id = try (@import("enrichment/context_dependency_store.zig").StatementAudience{ .source_id = 71, .sql_table_id = 72 }).encode(a);
            defer a.free(id);
            var page = try pageFrom(a, try encodeStatementPageAlloc(a, &.{ row, row }, true, id), .{
                .table_id = "srv:71",
                .request_json = "{\"sql\":{\"statement\":\"SELECT _id FROM docs\"}}",
                .k = 2,
                .evidence = true,
            });
            defer page.deinit(a);
            try std.testing.expectEqualStrings(id, page.statement_audience.?);
            try std.testing.expectEqualStrings(row.statement_artifact_inputs_json.?, page.rows[1].statement_artifact_inputs_json.?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "json host adapter round trips pages and lookups" {
    const alloc = std.testing.allocator;
    const Fake = struct {
        proposed: usize = 0,
        fn call(ptr: *anyopaque, a: Allocator, op: Op, req: []const u8) anyerror![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return switch (op) {
                .propose, .propose_work => blk: {
                    self.proposed += 1;
                    break :blk a.dupe(u8, "");
                },
                .is_leader => a.dupe(u8, "1"),
                .artifact_inputs_ready, .row_evidence_ready, .inherited_rows_ready, .statement_audience_ready => a.dupe(u8, "1"),
                .begin_work => a.dupe(u8, "scope"),
                .lookup => if (std.mem.indexOf(u8, req, "\"k1\"") != null) a.dupe(u8, "{\"value\":\"{\\\"x\\\":1}\"}") else a.dupe(u8, "{\"value\":null}"),
                .query, .request, .scan => encodePageAlloc(a, &.{.{ .key = @constCast("r1"), .value = @constCast("{\"t\":\"a\"}") }}, true),
                .edges => a.dupe(u8, "[{\"edge_type\":\"cites\",\"neighbor\":\"n2\",\"outgoing\":true},{\"edge_type\":\"refs\",\"neighbor\":\"n3\",\"outgoing\":false}]"),
                .artifacts => a.dupe(u8, "{\"tag\":\"x\"}"),
                .artifact_inputs => a.dupe(u8, "{\"values_json\":\"{\\\"tag\\\":\\\"x\\\"}\",\"inherited_source_table_ids\":[\"srv:3\"],\"complete\":true}"),
                .artifact_input_row_evidence => a.dupe(u8, "{\"capture\":{\"values_json\":\"{}\",\"inherited_source_table_ids\":[],\"complete\":true},\"rows\":null}"),
                .topology => a.dupe(u8, "{\"table_id\":\"srv:1\",\"inbound\":[]}"),
                .deliver => a.dupe(u8, ""),
            };
        }
    };
    var fake = Fake{};
    var host = Host{ .call = .{ .ptr = &fake, .call_fn = Fake.call } };
    try std.testing.expect(host.replication().isOwner());
    try host.replication().propose(alloc, .{ .inbox = &.{"n"} });
    try std.testing.expectEqual(@as(usize, 1), fake.proposed);
    const source = host.readSource();
    const hit = (try source.lookup_fn(source.ptr, alloc, "srv:2", "k1")).?;
    defer alloc.free(hit);
    try std.testing.expectEqualStrings("{\"x\":1}", hit);
    try std.testing.expect((try source.lookup_fn(source.ptr, alloc, "srv:2", "k2")) == null);
    var page = try source.query_fn(source.ptr, alloc, "srv:2", "{}", 0, 10);
    defer page.deinit(alloc);
    try std.testing.expectEqualStrings("r1", page.rows[0].key);
    var scanned = try source.scan_fn(source.ptr, alloc, "srv:2", "{}", "r0", 10);
    defer scanned.deinit(alloc);
    try std.testing.expectEqualStrings("r1", scanned.rows[0].key);
    const EdgeCase = struct {
        fn run(a: Allocator, reader: reader_mod.ReadSource) !void {
            const edges = try reader.edges_fn(reader.ptr, a, "srv:2", "refs", "n1", &.{}, .both, .{ .limit = 10 });
            defer resolution.freeEdges(a, edges);
            try std.testing.expectEqualStrings("n2", edges[0].neighbor);
            try std.testing.expectEqualStrings("n3", edges[1].neighbor);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, EdgeCase.run, .{source});
    const values = try source.artifacts_fn(source.ptr, alloc, "srv:2", "n1", &.{"tag"});
    defer alloc.free(values);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var remote: reader_mod.RemoteReader = .{ .source = source, .own_table_id = "srv:2" };
    const qualified = remote.reader();
    try std.testing.expect(try qualified.artifact_inputs_ready_fn.?(qualified.ptr, alloc));
    const capture = try qualified.artifact_inputs_fn.?(qualified.ptr, arena.allocator(), "", "n1", &.{"tag"});
    try std.testing.expectEqualStrings(values, capture.values_json);
    try std.testing.expectEqualStrings("srv:3", capture.inherited_source_table_ids[0]);
    try std.testing.expect(capture.complete);
    try std.testing.expect(try qualified.inherited_rows_ready_fn.?(qualified.ptr, alloc));
    try std.testing.expect(try qualified.statement_audience_ready_fn.?(qualified.ptr, alloc));
    const row_capture = try qualified.artifact_input_row_evidence_fn.?(qualified.ptr, arena.allocator(), "", "n1", &.{"tag"});
    try std.testing.expect(row_capture.complete);
    try std.testing.expect(row_capture.inherited_rows == null);
    try std.testing.expectEqualStrings("{\"tag\":\"x\"}", values);
    const topo = try host.topology().fetch(alloc);
    defer alloc.free(topo);
    try std.testing.expect(std.mem.indexOf(u8, topo, "srv:1") != null);
}
