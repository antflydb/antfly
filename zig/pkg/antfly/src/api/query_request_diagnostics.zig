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
const graph = @import("graph_request_diagnostics.zig");
const query_contract = @import("antfly_local_sources").api_query_contract;
const reranking = @import("antfly_reranking");

/// Owns structured diagnostics produced while executing one public query.
/// Storage lives on the request stack so reused worker threads and nested
/// internal queries cannot leak details between requests.
pub const Context = struct {
    candidate_names: []const []const u8 = &.{},
    candidate_arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator),
    missing_index: ?struct { alloc: std.mem.Allocator, name: []u8 } = null,

    validation: query_contract.ValidationDiagnosticStorage = .{},
    graph: graph.Context = .{},
    reranker_candidate_limit: reranking.CandidateLimitDiagnosticStorage = .{},

    fn clearIndexes(self: *Context) void {
        if (self.missing_index) |index| index.alloc.free(index.name);
        self.missing_index = null;
        self.candidate_names = &.{};
        _ = self.candidate_arena.reset(.free_all);
    }
};

threadlocal var active_context: ?*Context = null;

pub fn recordIndexCandidates(names: []const []const u8) !void {
    const context = active_context orelse return;
    context.clearIndexes();
    const scratch = context.candidate_arena.allocator();
    const owned = try scratch.alloc([]const u8, names.len);
    for (owned, names) |*slot, name| slot.* = try scratch.dupe(u8, name);
    context.candidate_names = owned;
}

pub fn indexCandidates() []const []const u8 {
    const context = active_context orelse return &.{};
    return context.candidate_names;
}

pub fn recordMissingIndex(alloc: std.mem.Allocator, name: []const u8) !void {
    const context = active_context orelse return;
    context.clearIndexes();
    context.missing_index = .{ .alloc = alloc, .name = try alloc.dupe(u8, name) };
}

pub fn missingIndex() ?[]const u8 {
    const context = active_context orelse return null;
    return if (context.missing_index) |index| index.name else null;
}

/// Binds request-owned diagnostic storage for synchronous query execution.
/// Bindings are stackable and restore the caller when an internal query exits.
pub const Scope = struct {
    previous: ?*Context,
    validation: query_contract.ValidationDiagnosticBinding,
    graph: graph.Scope,
    reranker_candidate_limit: reranking.CandidateLimitDiagnosticBinding,

    pub fn init(context: *Context) Scope {
        const previous = active_context;
        active_context = context;
        return .{
            .previous = previous,
            .validation = query_contract.bindValidationDiagnostic(&context.validation),
            .graph = graph.Scope.init(&context.graph),
            .reranker_candidate_limit = reranking.bindCandidateLimitDiagnostic(&context.reranker_candidate_limit),
        };
    }

    pub fn deinit(self: Scope) void {
        active_context.?.clearIndexes();
        active_context = self.previous;
        self.reranker_candidate_limit.deinit();
        self.graph.deinit();
        self.validation.deinit();
    }
};

pub fn reset() void {
    if (active_context) |context| context.clearIndexes();
    query_contract.resetValidationDiagnostic();
    graph.reset();
    reranking.resetCandidateLimitDiagnostic();
}

/// A single response body for standalone, multi-query and serverless routes.
/// Only literal field paths and messages leave request-owned storage.
fn takeValidationErrorBody(alloc: std.mem.Allocator, table_name: []const u8) !?[]u8 {
    const diagnostic = query_contract.takeValidationDiagnostic() orelse return null;
    return try validationErrorBody(alloc, table_name, diagnostic);
}

fn validationErrorBody(alloc: std.mem.Allocator, table_name: []const u8, diagnostic: query_contract.ValidationDiagnostic) ![]u8 {
    std.log.warn("public query validation failed table={s} pointer={s} reason={s}", .{ table_name, diagnostic.pointer, diagnostic.message });
    return try std.json.Stringify.valueAlloc(alloc, .{
        .@"error" = "invalid_query_request",
        .message = diagnostic.message,
        .pointer = diagnostic.pointer,
        .retryable = false,
    }, .{});
}

fn pointerToken(a: std.mem.Allocator, name: []const u8) ![]const u8 {
    const tilde = try std.mem.replaceOwned(u8, a, name, "~", "~0");
    return std.mem.replaceOwned(u8, a, tilde, "/", "~1");
}

fn graphErrorBody(alloc: std.mem.Allocator, body: []const u8) !?[]u8 {
    if (std.mem.indexOf(u8, body, "graph_queries") == null and std.mem.indexOf(u8, body, "\\u00") == null) return null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const Envelope = struct { graph_queries: ?std.json.ArrayHashMap(std.json.Value) = null };
    const input = record_reader.parseFromSliceLeaky(Envelope, a, body, .{ .ignore_unknown_fields = true }) catch |err|
        return if (err == error.OutOfMemory) error.OutOfMemory else null;
    const queries = input.graph_queries orelse return null;
    for (queries.map.keys(), queries.map.values()) |name, value| {
        const problem = query_contract.graphFieldError(value) orelse continue;
        const pointer = try std.fmt.allocPrint(a, "/graph_queries/{s}{s}{s}{s}{s}", .{
            try pointerToken(a, name),              if (problem.parent != null) "/" else "",      problem.parent orelse "",
            if (problem.field != null) "/" else "", try pointerToken(a, problem.field orelse ""),
        });
        return try std.json.Stringify.valueAlloc(alloc, .{
            .@"error" = "invalid_query_request",
            .operation = name,
            .pointer = pointer,
            .message = problem.message,
            .retryable = false,
        }, .{});
    }
    return null;
}

test "graph validation names the operation and escapes the JSON pointer" {
    const a = std.testing.allocator;
    const body = (try graphErrorBody(a,
        \\{"graph_queries":{"a/b":{"index":"g","traverse":{"fields":["title"]}}}}
    )).?;
    defer a.free(body);
    try std.testing.expect(std.mem.indexOf(u8, body, "/graph_queries/a~1b/traverse/fields") != null);
    const empty = (try graphErrorBody(a,
        \\{"graph\u005fqueries":{"g~1":{"index":"g","traverse":{"":1}}}}
    )).?;
    defer a.free(empty);
    try std.testing.expect(std.mem.indexOf(u8, empty, "/graph_queries/g~01/traverse/") != null);
    const extra = (try graphErrorBody(a,
        \\{"graph_queries":{"m":{"index":"g","match":{},"limit":1}}}
    )).?;
    defer a.free(extra);
    try std.testing.expect(std.mem.indexOf(u8, extra, "/graph_queries/m/limit") != null);
}

/// Catalog binding and generated envelopes can reject a query before canonical
/// parsing runs. Recover its canonical field diagnostic only on that error path;
/// successful queries incur no extra parse or allocation.
pub fn validationErrorBodyForRequest(alloc: std.mem.Allocator, table_name: []const u8, body: []const u8) !?[]u8 {
    if (try takeValidationErrorBody(alloc, table_name)) |error_body| return error_body;
    if (try graphErrorBody(alloc, body)) |detail| return detail;
    if (try missingGroupProjection(alloc, body, .group_or_match)) |diagnostic|
        return try validationErrorBody(alloc, table_name, diagnostic);
    var context: Context = .{};
    const scope = Scope.init(&context);
    defer scope.deinit();
    var parsed = query_contract.parseQueryRequest(alloc, null, table_name, body) catch |err| {
        if (err == error.OutOfMemory) return err;
        return takeValidationErrorBody(alloc, table_name);
    };
    defer parsed.deinit(alloc);
    return null;
}

/// The generated envelope requires matches.fields. Inspect only that path when
/// the decoder reports a missing member; canonical query planning may allocate
/// for unrelated inputs and publish execution diagnostics.
pub fn globalEnvelopeErrorBody(alloc: std.mem.Allocator, body: []const u8, err: anyerror) !?[]u8 {
    if (err == error.OutOfMemory) return error.OutOfMemory;
    if (try graphErrorBody(alloc, body)) |detail| return detail;
    if (err != error.MissingField) return null;

    const diagnostic = (try missingGroupProjection(alloc, body, .match_only)) orelse return null;
    return try validationErrorBody(alloc, "", diagnostic);
}

fn missingGroupProjection(alloc: std.mem.Allocator, body: []const u8, mode: enum { group_or_match, match_only }) !?query_contract.ValidationDiagnostic {
    if (std.mem.indexOf(u8, body, "\"group_by\"") == null and std.mem.indexOf(u8, body, "\\u00") == null) return null;
    const Matches = struct { fields: ant_json.BorrowedValue = .{ .json = "" } };
    const Group = struct { matches: ?Matches = null };
    const Hierarchy = struct { group_by: ?Group = null };
    const Envelope = struct { hierarchy: ?Hierarchy = null, fields: ?ant_json.BorrowedValue = null };

    const parsed = record_reader.parseFromSlice(Envelope, alloc, body, .{ .ignore_unknown_fields = true }) catch |err|
        return if (err == error.OutOfMemory) error.OutOfMemory else null;
    defer parsed.deinit();
    const hierarchy = parsed.value.hierarchy orelse return null;
    const group = hierarchy.group_by orelse return null;
    if (group.matches) |matches| {
        if (matches.fields.json.len == 0) return query_contract.missing_match_fields_diagnostic;
    }
    if (mode == .group_or_match and parsed.value.fields == null) return query_contract.missing_group_fields_diagnostic;
    return null;
}

test "hierarchy validation body survives rejection before canonical dispatch" {
    const alloc = std.testing.allocator;
    const body = (try validationErrorBodyForRequest(alloc, "docs",
        \\{"fields":[],"hierarchy":{"group_by":{"level":"source","matches":{}}}}
    )).?;
    defer alloc.free(body);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, body, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("/hierarchy/group_by/matches/fields", parsed.value.object.get("pointer").?.string);
    try std.testing.expect((try validationErrorBodyForRequest(alloc, "docs", "{\"bad\":true}")) == null);

    // A rejected global envelope owns its diagnostic even with another query bound.
    var outer: Context = .{};
    const scope = Scope.init(&outer);
    defer scope.deinit();
    outer.validation.diagnostic = .{ .pointer = "/order_by", .message = "outer query" };
    // An unrelated vector must fit through the diagnostic path without building a DOM.
    const numbers: [8192][2]u8 = @splat("0,".*);
    const large_body = "{\"embeddings\":[" ++ std.mem.asBytes(&numbers).* ++
        "0],\"hierarchy\":{\"group_by\":{\"level\":\"source\",\"m\\u0061tches\":{}}}}";
    var scratch: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    const global = (try globalEnvelopeErrorBody(fixed.allocator(), large_body, error.MissingField)).?;
    defer fixed.allocator().free(global);
    var detail = try std.json.parseFromSlice(std.json.Value, alloc, global, .{});
    defer detail.deinit();
    try std.testing.expectEqualStrings("/hierarchy/group_by/matches/fields", detail.value.object.get("pointer").?.string);
    try std.testing.expectEqualStrings("/order_by", query_contract.takeValidationDiagnostic().?.pointer);

    const joined = (try validationErrorBodyForRequest(alloc, "docs",
        \\{"join":{"right_table":"other","on":{"left_field":"id","right_field":"id"}},"hierarchy":{"group_by":{"level":"unit"}}}
    )).?;
    defer alloc.free(joined);
    var joined_detail = try std.json.parseFromSlice(std.json.Value, alloc, joined, .{});
    defer joined_detail.deinit();
    try std.testing.expectEqualStrings("/fields", joined_detail.value.object.get("pointer").?.string);

    try std.testing.expect((try globalEnvelopeErrorBody(alloc, large_body, error.InvalidQueryRequest)) == null);
    try std.testing.expectError(error.OutOfMemory, globalEnvelopeErrorBody(alloc, large_body, error.OutOfMemory));
    try std.testing.expect((try globalEnvelopeErrorBody(alloc,
        \\{"hierarchy":{"ancestors":{"unit":{}},"group_by":{"matches":{"fields":[]}}}}
    , error.MissingField)) == null);
}

test "nested query scopes restore their caller reranker diagnostic" {
    var outer: Context = .{};
    const outer_scope = Scope.init(&outer);
    defer outer_scope.deinit();
    outer.reranker_candidate_limit.diagnostic = .{ .provider = .cohere, .maximum = 1000 };

    var inner: Context = .{};
    const inner_scope = Scope.init(&inner);
    inner.reranker_candidate_limit.diagnostic = .{ .provider = .vertex, .maximum = 200 };
    try std.testing.expectEqual(reranking.Provider.vertex, reranking.takeCandidateLimitDiagnostic().?.provider);
    inner_scope.deinit();

    try std.testing.expectEqual(reranking.Provider.cohere, reranking.takeCandidateLimitDiagnostic().?.provider);
}

test "missing index diagnostics retain full names and restore the enclosing query" {
    var outer: Context = .{};
    const outer_scope = Scope.init(&outer);
    defer outer_scope.deinit();
    const prefix: [255]u8 = @splat('a');
    const name = prefix ++ "é".*;
    try recordMissingIndex(std.testing.allocator, &name);
    {
        var inner: Context = .{};
        const inner_scope = Scope.init(&inner);
        defer inner_scope.deinit();
        try std.testing.expect(missingIndex() == null);
        try recordMissingIndex(std.testing.allocator, "inner");
        reset();
        try std.testing.expect(missingIndex() == null);
    }
    try std.testing.expectEqualStrings(&name, missingIndex().?);
}

test "index candidates preserve all names within their query scope" {
    var context: Context = .{};
    const scope = Scope.init(&context);
    defer scope.deinit();
    const long: [1024]u8 = @splat('a');
    try recordIndexCandidates(&.{ &long, "with,comma" });
    {
        var inner: Context = .{};
        const nested = Scope.init(&inner);
        defer nested.deinit();
        try std.testing.expectEqual(@as(usize, 0), indexCandidates().len);
    }
    try std.testing.expectEqualStrings(&long, indexCandidates()[0]);
    try std.testing.expectEqualStrings("with,comma", indexCandidates()[1]);
}
